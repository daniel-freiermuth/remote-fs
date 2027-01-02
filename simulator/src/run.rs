use crate::Rng;
use crate::disk::{Crash, Job, PART, SimDisk, ask, compare_parts, handle, work};
use crate::tables::{ClientTables, ServerTables};
use holdall_core::client::{self, Client, Error, Prepared, Recovered, Unknown, View};
use holdall_core::disk::{ClientDisk, ClientLists, Database};
use holdall_core::protocol::{
    Action, Attributes, ChangeId, Content, Kind, Node, NodeId, Outcome, ROOT, Refusal, Request, Response, Seq,
};
use holdall_core::server::{self, Server, Work};
use std::collections::{BTreeMap, BTreeSet};

/// So few that everything takes several messages.
pub const SERVER_LIMITS: server::Limits = server::Limits { part_size: PART, feed_nodes: 3, compare_parts: 2 };
const NAMES: [&str; 5] = ["a", "b", "c.txt", "d.txt", "tmp"];
/// Content that several users may create independently.
const COMMON: &[u8] = b"same everywhere";

#[derive(Debug, Clone, Copy)]
pub struct Config {
    pub clients: usize,
    pub steps: usize,
    pub power_cuts: bool,
    /// Mostly edits of the same few files instead of all operations.
    pub edits_only: bool,
}

/// Some clients send very few changes at once, so that others have to wait.
pub fn client_limits(seed: u64) -> client::Limits {
    let changes_per_poll = [1, 3, 1_000][(seed % 3) as usize];
    client::Limits { part_size: PART, upload_per_poll: 4 * PART, compare_per_poll: 2, changes_per_poll }
}

#[derive(Debug, Default, Clone, Copy)]
pub struct Stats {
    pub operations: usize,
    pub process_crashes: usize,
    pub power_cuts: usize,
    pub server_crashes: usize,
    pub lost_messages: usize,
    pub repeated_messages: usize,
    pub damaged_parts: usize,
    pub copied_parts: usize,
    pub refusals: usize,
    pub conflict_copies: usize,
    pub merges: usize,
    pub deletes_undone: usize,
    pub new_devices: usize,
    pub added_again: usize,
    pub folders_requested: usize,
    pub names_requested: usize,
    /// Operations before the complete list was known.
    pub early_operations: usize,
}

impl std::ops::AddAssign for Stats {
    fn add_assign(&mut self, o: Self) {
        self.operations += o.operations;
        self.process_crashes += o.process_crashes;
        self.power_cuts += o.power_cuts;
        self.server_crashes += o.server_crashes;
        self.lost_messages += o.lost_messages;
        self.repeated_messages += o.repeated_messages;
        self.damaged_parts += o.damaged_parts;
        self.copied_parts += o.copied_parts;
        self.refusals += o.refusals;
        self.conflict_copies += o.conflict_copies;
        self.merges += o.merges;
        self.deletes_undone += o.deletes_undone;
        self.new_devices += o.new_devices;
        self.added_again += o.added_again;
        self.folders_requested += o.folders_requested;
        self.names_requested += o.names_requested;
        self.early_operations += o.early_operations;
    }
}

type Tree = BTreeMap<String, (Option<Content>, Attributes)>;

/// What one operation meant for saved content: `saved` must be kept from now
/// on, `replaced` was seen and given up by the user.
#[derive(Debug, Clone, Default)]
struct Effect {
    saved: Option<Content>,
    replaced: Option<Content>,
    /// The file that held `replaced`.
    node: Option<NodeId>,
}

/// How far a client has got with making everything durable, while its user goes
/// on. `covered` is how many of the recent effects it includes.
enum Saving {
    Contents { unsynced: Vec<Content>, covered: usize },
    Records { unsynced: Vec<Content>, covered: usize },
    Database { prepared: Prepared, commits: u64, on_disk: usize, covered: usize },
    Cleaning,
}

struct Machine {
    /// Changes when a new laptop takes the place of an old one, or when this one
    /// is added again.
    device: u32,
    /// Its first number.
    first_device: u32,
    client: Client<SimDisk<ClientTables>>,
    /// The server's last change when this device was added.
    added: Seq,
    /// The server's last change when each folder or name was first asked for.
    asked: BTreeMap<Unknown, Seq>,
    /// Effects a power cut may still undo.
    recent: Vec<Effect>,
    saving: Option<Saving>,
    has_access: bool,
}

impl Machine {
    fn new(device: u32, added: Seq, limits: client::Limits) -> Self {
        let (client, _) = Client::start(SimDisk::default(), device, limits).expect("no crash armed");
        Self {
            device,
            first_device: device,
            client,
            added,
            asked: BTreeMap::new(),
            recent: Vec::new(),
            saving: None,
            has_access: true,
        }
    }
}

enum Message {
    ToServer(usize, Request),
    ToClient(usize, Response),
}

struct World {
    rng: Rng,
    config: Config,
    limits: client::Limits,
    /// Messages delivered per network step; varies between runs.
    network_speed: usize,
    machines: Vec<Machine>,
    server: Server<SimDisk<ServerTables>>,
    network: Vec<Message>,
    /// What the server does while other requests go on.
    working: Vec<Work<Job>>,
    /// What the server may only tell once enough transactions are durable.
    held: Vec<(u64, usize, Response)>,
    /// The transactions that a sync will make durable, for server and disk.
    syncing: Option<(u64, usize)>,
    /// The server finishes everything before it goes on.
    patient: bool,
    last_device: u32,
    next_token: u64,
    /// Everything ever saved, computed from what the user wrote.
    written: BTreeSet<Content>,
    /// Saved content and how often a user gave it up.
    saved: BTreeMap<Content, usize>,
    /// How everything on the server was after some changes.
    past: BTreeMap<Seq, BTreeMap<NodeId, Node>>,
    /// With one client, the exact expected tree.
    expected: Option<Tree>,
    stats: Stats,
    /// Print what happens. Must not change what happens.
    log: bool,
    now: usize,
}

pub fn run(seed: u64, config: Config, log: bool) -> Stats {
    let server = Server::start(SimDisk::default(), SERVER_LIMITS, [1; 16]).expect("no crash armed");
    let limits = client_limits(seed);
    let machines = (0..config.clients).map(|i| Machine::new(i as u32 + 1, 0, limits)).collect();
    let mut rng = Rng::new(seed);
    let mut world = World {
        network_speed: [1, 3, 12][rng.below(3)],
        rng,
        config,
        limits,
        machines,
        server,
        network: Vec::new(),
        working: Vec::new(),
        held: Vec::new(),
        syncing: None,
        patient: false,
        last_device: config.clients as u32,
        next_token: 0,
        written: BTreeSet::from([Content::of(COMMON)]),
        saved: BTreeMap::new(),
        past: BTreeMap::new(),
        expected: (config.clients == 1 && !config.power_cuts).then(Tree::new),
        stats: Stats::default(),
        log,
        now: 0,
    };
    for now in 1..=config.steps {
        world.now = now;
        world.step();
        if now % 20 == 0 {
            world.past.insert(world.server.state().seq, world.server.disk.lists().nodes.clone());
        }
    }
    world.log(|| "everything works again, all changes must arrive".into());
    world.settle();
    world.check();
    world.stats.copied_parts = world.server.disk.copied_parts;
    world.stats
}

/// One line for the log.
fn describe(message: &Message) -> String {
    let nodes = |nodes: &[Node]| {
        if nodes.is_empty() {
            return "nothing".into();
        }
        let list = nodes.iter().map(|n| {
            let deleted = if n.deleted { " deleted" } else { "" };
            format!("{}{}{deleted}", n.name, n.content.map_or_default(|c| format!(" {c:?}")))
        });
        list.collect::<Vec<_>>().join(", ")
    };
    match message {
        Message::ToServer(i, request) => {
            let what = match request {
                Request::Feed { since } => format!("what changed after {since}?"),
                Request::Folder { after, .. } => format!("what is in this folder after \"{after}\"?"),
                Request::Name { name, .. } => format!("what is {name}?"),
                Request::Offer { content } => format!("which parts of {content:?} are missing?"),
                Request::Part { content, offset, .. } => format!("part of {content:?} at {offset}"),
                Request::Compare { content, first, hashes, .. } => {
                    format!("hashes of {} parts of {content:?} from number {first}", hashes.len())
                }
                Request::Commit { changes } => {
                    let list = changes.iter().map(|c| match &c.action {
                        Action::Create { name, content: Some(content), .. } => format!("create {name} {content:?}"),
                        Action::Create { name, .. } => format!("create folder {name}"),
                        Action::SetContent { base, content, .. } => format!("replace version {base} by {content:?}"),
                        Action::SetAttributes { base, .. } => format!("set attributes of version {base}"),
                        Action::Move { base, name, .. } => format!("move version {base} to {name}"),
                        Action::Delete { base } => format!("delete version {base}"),
                    });
                    format!("please record: {}", list.collect::<Vec<_>>().join(", "))
                }
            };
            format!("laptop {} to server: {what}", i + 1)
        }
        Message::ToClient(i, response) => {
            let what = match response {
                Response::Feed { since, upto, nodes: list, .. } => {
                    format!("changes {since} to {upto}: {}", nodes(list))
                }
                Response::Folder { nodes: list, .. } | Response::Name { nodes: list, .. } => {
                    format!("found: {}", nodes(list))
                }
                Response::Missing { content, offsets, .. } if offsets.is_empty() => format!("{content:?} is complete"),
                Response::Missing { content, offsets, compared } => {
                    format!("{content:?} is missing parts at {offsets:?}, compared {compared}")
                }
                Response::Denied { content } => format!("{content:?} is not allowed"),
                Response::Results(results) => {
                    let list = results.iter().map(|(_, outcome)| match outcome {
                        Outcome::Done(n) => format!("done, version {} of {}", n.seq, n.name),
                        Outcome::Merged(n) => format!("same as {}", n.name),
                        Outcome::Conflict { copy, .. } => format!("conflict, saved as {}", copy.name),
                        Outcome::Refused(why) => format!("refused, {why:?}"),
                        Outcome::NeedContent => "content is missing".into(),
                    });
                    list.collect::<Vec<_>>().join("; ")
                }
            };
            format!("server to laptop {}: {what}", i + 1)
        }
    }
}

fn tree(client: &Client<SimDisk<ClientTables>>) -> Tree {
    fn walk(client: &Client<SimDisk<ClientTables>>, folder: NodeId, path: &str, out: &mut Tree) {
        for v in client.known_children(folder) {
            let path = format!("{path}/{}", v.name);
            assert!(out.insert(path.clone(), (v.content, v.attributes)).is_none(), "two entries named {path}");
            if v.kind == Kind::Folder {
                walk(client, v.id, &path, out);
            }
        }
    }
    let mut out = Tree::new();
    walk(client, ROOT, "", &mut out);
    out
}

impl World {
    fn log(&self, text: impl FnOnce() -> String) {
        if self.log {
            println!("{:>4}  {}", self.now, text());
        }
    }

    fn path(&self, i: usize, id: NodeId) -> String {
        match self.machines[i].client.get(id) {
            Some(v) if id != ROOT => format!("{}/{}", self.path(i, v.parent), v.name),
            _ => String::new(),
        }
    }

    fn step(&mut self) {
        let i = self.rng.below(self.machines.len());
        match self.rng.below(100) {
            0..30 => self.operate(i),
            30..36 => self.poll(i),
            36..50 => self.save_a_bit(i),
            50..86 => {
                for _ in 0..self.network_speed {
                    self.deliver();
                }
                if !self.working.is_empty() && self.rng.percent(30) {
                    self.work();
                }
                if self.rng.percent(30) {
                    self.sync_server();
                }
            }
            86 if self.config.clients > 1 && self.rng.percent(60) => self.replace_device(i),
            86 if self.rng.percent(40) => self.add_again(i),
            86 => {
                let m = &mut self.machines[i];
                if m.client.retry().is_err() {
                    self.crash_client(i, None);
                }
            }
            87..88 => {
                // Some programs keep files open for writing.
                let held: BTreeSet<NodeId> =
                    (0..self.rng.below(3)).filter_map(|_| self.any_node(i)).map(|v| v.id).collect();
                self.log(|| format!("laptop {}: {} files are open for writing now", i + 1, held.len()));
                self.machines[i].client.set_held(held.clone());
                // Those that stay open for long are sent anyway.
                for id in held {
                    if self.rng.percent(50) {
                        self.machines[i].client.send_early(id);
                    }
                }
            }
            88..91 => {
                self.log(|| format!("laptop {}: makes everything durable", i + 1));
                self.finish_saving(i);
                let m = &mut self.machines[i];
                if m.client.flush().is_err() {
                    self.crash_client(i, None);
                } else {
                    m.recent.clear();
                }
            }
            91..94 => {
                let n = self.rng.below(25);
                self.log(|| format!("laptop {}: will fail after {n} more disk operations", i + 1));
                self.machines[i].client.disk.arm(n);
            }
            94..95 => self.crash_client(i, None),
            95..97 => {
                let n = self.rng.below(12);
                self.log(|| format!("server: will fail after {n} more disk operations"));
                self.server.disk.arm(n);
            }
            97..98 => self.crash_server(),
            // Access comes back faster than it goes, or little would happen.
            98 => {
                self.log(|| format!("laptop {}: loses its access", i + 1));
                self.machines[i].has_access = false;
            }
            _ => {
                self.log(|| "everyone has access".into());
                self.machines.iter_mut().for_each(|m| m.has_access = true);
            }
        }
    }

    /// A new laptop starts with an empty list.
    fn replace_device(&mut self, i: usize) {
        let m = &self.machines[i];
        if m.client.state().records.is_empty() && m.client.is_durable() {
            self.log(|| format!("laptop {}: replaced by a new one", i + 1));
            self.stats.new_devices += 1;
            self.last_device += 1;
            self.machines[i] = Machine::new(self.last_device, self.server.durable(), self.limits);
            self.disconnect(i);
        }
    }

    /// The same laptop with its data folder, but the server knows it by another
    /// number. Nobody hears the answers to the old one.
    fn add_again(&mut self, i: usize) {
        self.crash_client(i, None);
        self.last_device += 1;
        self.log(|| format!("laptop {}: added again as device {}", i + 1, self.last_device));
        self.stats.added_again += 1;
        let m = &mut self.machines[i];
        m.saving = None;
        m.device = self.last_device;
        let disk = std::mem::take(&mut m.client.disk);
        m.client = Client::start(disk, m.device, self.limits).expect("no crash armed").0;
        self.disconnect(i);
    }

    fn disconnect(&mut self, i: usize) {
        self.network.retain(|m| !matches!(m, Message::ToServer(at, _) | Message::ToClient(at, _) if *at == i));
        self.held.retain(|(_, at, _)| *at != i);
    }

    // ---- Users ----

    fn attributes(&mut self) -> Attributes {
        Attributes { modified: self.rng.below(1000) as i64, executable: self.rng.percent(20) }
    }

    fn token(&mut self) -> Vec<u8> {
        if self.rng.percent(8) {
            return COMMON.to_vec();
        }
        self.next_token += 1;
        let padding = self.rng.below(14);
        // Everything after the first part is similar in all of them.
        let start = format!("{}:", self.next_token);
        let bytes = format!("{start:x<5}{}", "x".repeat(padding)).into_bytes();
        self.written.insert(Content::of(&bytes));
        bytes
    }

    fn any_node(&mut self, i: usize) -> Option<View> {
        let mut all = Vec::new();
        let mut folders = vec![ROOT];
        while let Some(folder) = folders.pop() {
            for v in self.machines[i].client.known_children(folder) {
                if v.kind == Kind::Folder {
                    folders.push(v.id);
                }
                all.push(v);
            }
        }
        self.rng.pick(&all).cloned()
    }

    fn any_folder(&mut self, i: usize) -> NodeId {
        match self.any_node(i) {
            Some(v) if v.kind == Kind::Folder => v.id,
            Some(v) if self.rng.percent(60) => v.parent,
            _ => ROOT,
        }
    }

    /// What a program sees may be old, but never incomplete.
    fn check_folders(&self, i: usize) {
        let Machine { client, asked, device, first_device, added, .. } = &self.machines[i];
        let server = &self.server.disk.lists().nodes;
        let synced = |id| client.disk.lists().synced(id);
        let state = client.state();
        assert!(!state.listed || state.cursor >= *added, "the list was taken for complete too early");
        let folders = server.values().filter(|n| n.kind == Kind::Folder).map(|n| n.id);
        for folder in folders.chain([ROOT]) {
            let nothing = client.lookup(folder, "never used");
            if client.children(folder).is_err() {
                let unknown = Unknown::Name(folder, "never used".into());
                assert_eq!(nothing, Err(Error::NotLoaded(unknown)), "a missing name may be unknown");
                for name in NAMES {
                    if client.lookup(folder, name) != Ok(None) {
                        continue;
                    }
                    let asked = asked.get(&Unknown::Name(folder, name.into()));
                    let asked = asked.expect("a name is free without asking");
                    let taken = server.values().find(|n| {
                        (n.parent, n.name.as_str(), n.deleted) == (folder, name, false)
                            && n.seq <= *asked
                            && !state.records.contains_key(&n.id)
                    });
                    assert_eq!(taken, None, "a taken name is shown as free");
                }
                continue;
            }
            assert_eq!(nothing, Ok(None));
            let known_until = match asked.get(&Unknown::Folder(folder)) {
                _ if state.listed => state.cursor,
                Some(seq) => *seq,
                // Our own new folder.
                None if (*first_device..=*device).contains(&folder.device) => 0,
                None => panic!("{folder:?} was never asked for"),
            };
            if let Some(n) = server.get(&folder).filter(|n| n.seq <= known_until) {
                assert_eq!(synced(folder).as_ref(), Some(n), "an opened folder is outdated");
            }
            for n in server.values().filter(|n| n.parent == folder && !n.deleted && n.seq <= known_until) {
                assert_eq!(synced(n.id).as_ref(), Some(n), "an opened folder is incomplete");
                if !state.records.contains_key(&n.id) {
                    let found = client.lookup(folder, &n.name).expect("loaded").expect("it exists");
                    let local = |id| state.records.contains_key(&id) || synced(id).is_some_and(|n| n.deleted);
                    assert!(found.id == n.id || local(found.id), "found an old file");
                }
            }
        }
    }

    fn operate(&mut self, i: usize) {
        if !self.machines[i].client.state().listed || self.rng.percent(5) {
            self.check_folders(i);
        }
        self.stats.operations += 1;
        let before = self.expected.is_some().then(|| tree(&self.machines[i].client));
        let mut effect = Effect::default();
        let names = if self.config.edits_only { &NAMES[2..4] } else { &NAMES[..] };
        let name = names[self.rng.below(names.len())];
        let attributes = self.attributes();
        let kind = if self.config.edits_only { [2, 2, 2, 2, 7, 9, 10][self.rng.below(7)] } else { self.rng.below(12) };
        let result = match kind {
            0..2 => {
                let folder = self.any_folder(i);
                self.log(|| format!("laptop {}: create folder {}/{name}", i + 1, self.path(i, folder)));
                let m = &mut self.machines[i];
                m.client.create_folder(folder, name, attributes).map(|_| ())
            }
            2..7 => {
                let folder = self.any_folder(i);
                let bytes = self.token();
                let content = Content::of(&bytes);
                self.log(|| format!("laptop {}: save {}/{name} {content:?}", i + 1, self.path(i, folder)));
                effect.saved = Some(content);
                match self.machines[i].client.lookup(folder, name) {
                    Err(e) => Err(e),
                    Ok(None) => {
                        let m = &mut self.machines[i];
                        m.client.create_file(folder, name, bytes, attributes).map(|_| ())
                    }
                    Ok(Some(v)) if v.kind == Kind::Folder => Err(Error::Exists),
                    Ok(Some(v)) => {
                        effect.replaced = v.content;
                        effect.node = Some(v.id);
                        let handle = self.machines[i].client.open(v.id).expect("just seen");
                        // The world moves on while the program has the file open.
                        for _ in 0..self.rng.below(4) {
                            self.deliver_to_open(i);
                        }
                        let m = &mut self.machines[i];
                        m.client.close(handle, bytes, attributes).map(|_| ())
                    }
                }
            }
            7..9 => match self.any_node(i) {
                None => Ok(()),
                Some(v) => {
                    let folder = self.any_folder(i);
                    let target = self.machines[i].client.lookup(folder, name).ok().flatten();
                    let target = target.filter(|t| t.id != v.id);
                    effect.node = target.as_ref().map(|t| t.id);
                    effect.replaced = target.and_then(|t| t.content);
                    self.log(|| {
                        format!("laptop {}: move {} to {}/{name}", i + 1, self.path(i, v.id), self.path(i, folder))
                    });
                    let m = &mut self.machines[i];
                    m.client.rename(v.id, folder, name)
                }
            },
            9 => match self.any_node(i) {
                None => Ok(()),
                Some(v) => {
                    effect.replaced = v.content;
                    effect.node = Some(v.id);
                    self.log(|| format!("laptop {}: delete {}", i + 1, self.path(i, v.id)));
                    let m = &mut self.machines[i];
                    m.client.remove(v.id)
                }
            },
            _ => match self.any_node(i) {
                None => Ok(()),
                Some(v) => {
                    self.log(|| format!("laptop {}: set attributes of {}", i + 1, self.path(i, v.id)));
                    let m = &mut self.machines[i];
                    m.client.set_attributes(v.id, attributes)
                }
            },
        };
        if let Err(e) = &result {
            self.log(|| match e {
                Error::NotLoaded(_) => "          must ask the server first".into(),
                e => format!("          not done: {e:?}"),
            });
        }
        match result {
            Ok(()) => {
                self.stats.early_operations += usize::from(!self.machines[i].client.state().listed);
                self.happened(&effect);
                self.machines[i].recent.push(effect);
                if self.expected.is_some() {
                    self.expected = Some(tree(&self.machines[i].client));
                }
            }
            Err(Error::Stopped) => {
                self.happened(&effect);
                self.crash_client(i, Some(effect));
                if let Some(expected) = &self.expected {
                    // Interrupted: either nothing or everything happened. The
                    // caller cannot know which, so only "nothing" or a
                    // difference made by this one operation is allowed.
                    let now = tree(&self.machines[i].client);
                    let before = before.expect("taken with expected");
                    let changed = now.iter().filter(|e| before.get(e.0) != Some(e.1)).count();
                    assert!(
                        now == *expected || changed <= 1 || now.len() == before.len(),
                        "crash did more than one operation"
                    );
                    self.expected = Some(now);
                }
            }
            Err(Error::NotLoaded(unknown)) => {
                match unknown {
                    Unknown::Folder(_) => self.stats.folders_requested += 1,
                    Unknown::Name(..) => self.stats.names_requested += 1,
                }
                let mut requests = self.machines[i].client.ask(&unknown);
                assert!(!requests.is_empty(), "it isn't known");
                if let (Unknown::Name(folder, _), true) = (&unknown, self.rng.percent(20)) {
                    // Happens after many names.
                    requests = self.machines[i].client.ask(&Unknown::Folder(*folder));
                }
                let seq = self.server.durable();
                for request in requests {
                    let asked = match &request {
                        Request::Folder { folder, .. } => Unknown::Folder(*folder),
                        Request::Name { folder, name } => Unknown::Name(*folder, name.clone()),
                        other => panic!("unexpected {other:?}"),
                    };
                    self.machines[i].asked.entry(asked).or_insert(seq);
                    self.network.push(Message::ToServer(i, request));
                }
            }
            Err(_) => {}
        }
    }

    fn happened(&mut self, effect: &Effect) {
        let common = Content::of(COMMON);
        if let Some(h) = effect.saved.filter(|h| *h != common) {
            self.saved.entry(h).or_insert(0);
        }
        if let Some(h) = effect.replaced.filter(|h| *h != common) {
            *self.saved.entry(h).or_insert(0) += 1;
        }
    }

    // ---- Failures ----

    fn crash_client(&mut self, i: usize, interrupted: Option<Effect>) {
        let crash = if self.config.power_cuts && self.rng.percent(50) { Crash::Power } else { Crash::Process };
        match crash {
            Crash::Process => self.stats.process_crashes += 1,
            Crash::Power => self.stats.power_cuts += 1,
        }
        self.log(|| format!("laptop {}: {}, starts again", i + 1, crash.name()));
        // If only an operation has failed, the client still goes on with this.
        let goes_on = crash == Crash::Process && self.rng.percent(50);
        let m = &mut self.machines[i];
        if !goes_on {
            m.saving = None;
        }
        m.client.disk.crash(crash, &mut self.rng);
        m.client.restart().expect("no crash armed");
        m.asked.clear();
        // Nobody waits for these any more.
        self.network.retain(|message| match message {
            Message::ToServer(to, Request::Folder { .. } | Request::Name { .. })
            | Message::ToClient(to, Response::Folder { .. } | Response::Name { .. }) => *to != i,
            _ => true,
        });
        self.held.retain(|(_, to, response)| {
            *to != i || !matches!(response, Response::Folder { .. } | Response::Name { .. })
        });
        let m = &mut self.machines[i];
        for hash in m.client.unconfirmed() {
            let intact = m.client.disk.peek(hash).is_some_and(|b| Content::of(b) == hash);
            assert!(intact, "pending content {hash:?} is damaged after a restart");
        }
        for hash in m.client.state().synced_contents() {
            let damaged = m.client.disk.peek(hash).is_some_and(|b| Content::of(b) != hash);
            assert!(!damaged, "content {hash:?} is damaged, but trusted");
        }

        // Which of the unconfirmed operations are still there?
        // Pending files count even while their folder is only half received.
        let files = visible_files(&m.client);
        let mut visible: BTreeSet<Content> = files.iter().map(|(_, h)| *h).collect();
        visible.extend(m.client.unconfirmed());
        let mut uncertain: Vec<Effect> = if crash == Crash::Power { std::mem::take(&mut m.recent) } else { Vec::new() };
        uncertain.extend(interrupted);
        let mut survived_later: BTreeSet<Content> = BTreeSet::new();
        for effect in uncertain.iter().rev() {
            let survived = match (effect.saved, effect.replaced) {
                (Some(s), _) => visible.contains(&s) || survived_later.contains(&s),
                (None, Some(r)) => !effect.node.is_some_and(|n| files.contains(&(n, r))),
                (None, None) => true,
            };
            if survived {
                survived_later.extend(effect.replaced);
                continue;
            }
            if let Some(s) = effect.saved {
                self.saved.remove(&s);
            }
            if let Some(count) = effect.replaced.and_then(|r| self.saved.get_mut(&r)) {
                *count -= 1;
            }
        }
    }

    fn crash_server(&mut self) {
        self.stats.server_crashes += 1;
        let crash = if self.config.power_cuts && self.rng.percent(50) { Crash::Power } else { Crash::Process };
        self.log(|| format!("server: {}, starts again", crash.name()));
        self.server.disk.crash(crash, &mut self.rng);
        self.working.clear();
        self.held.clear();
        self.syncing = None;
        self.server.restart().expect("no crash armed");
        // A power cut may have undone the last changes, and others get their numbers.
        let last = self.server.state().seq;
        self.past.retain(|seq, _| *seq <= last);
    }

    // ---- Network ----

    /// One step of making everything durable.
    fn save_a_bit(&mut self, i: usize) {
        let m = &mut self.machines[i];
        let done = match m.saving.take() {
            None => {
                let (unsynced, covered) = (m.client.unsynced(), m.recent.len());
                m.saving = Some(Saving::Contents { unsynced, covered });
                Ok(None)
            }
            Some(Saving::Contents { unsynced, covered }) => m.client.disk.sync_contents(&unsynced).map(|()| {
                m.saving = Some(Saving::Records { unsynced, covered });
                None
            }),
            Some(Saving::Records { unsynced, covered }) => {
                compare_parts(&mut m.client, &mut self.rng);
                m.client.contents_synced(&unsynced).and_then(|()| m.client.prepare()).map(|prepared| {
                    let (commits, on_disk) = (m.client.commits(), m.client.disk.commits());
                    m.saving = Some(Saving::Database { prepared, commits, on_disk, covered });
                    None
                })
            }
            Some(Saving::Database { prepared, commits, on_disk, covered }) => {
                m.client.disk.sync_first(on_disk).map(|()| {
                    m.client.db_synced(commits);
                    m.saving = Some(Saving::Cleaning);
                    m.recent.drain(..covered);
                    Some(m.client.release(prepared).expect("the database is synced"))
                })
            }
            Some(Saving::Cleaning) => m.client.clean_up(1).map(|more| {
                m.saving = more.then_some(Saving::Cleaning);
                None
            }),
        };
        match done {
            Err(_) => self.crash_client(i, None),
            Ok(None) => self.log(|| format!("laptop {}: goes on making everything durable", i + 1)),
            Ok(Some(requests)) => {
                self.log(|| format!("laptop {}: earlier changes are durable, {} messages", i + 1, requests.len()));
                self.send(i, requests);
            }
        }
    }

    /// Only one attempt runs at a time.
    fn finish_saving(&mut self, i: usize) {
        while self.machines[i].saving.is_some() {
            self.save_a_bit(i);
        }
    }

    fn poll(&mut self, i: usize) {
        self.finish_saving(i);
        let m = &mut self.machines[i];
        compare_parts(&mut m.client, &mut self.rng);
        match m.client.poll() {
            Err(_) => self.crash_client(i, None),
            Ok(requests) => {
                assert!(m.client.is_durable(), "sent something that is not durable");
                m.recent.clear();
                self.log(|| format!("laptop {}: makes everything durable, sends {} messages", i + 1, requests.len()));
                self.send(i, requests);
            }
        }
    }

    fn send(&mut self, i: usize, requests: Vec<Request>) {
        let disk = &self.machines[i].client.disk;
        for request in &requests {
            let contents: Vec<Content> = match request {
                Request::Offer { content } | Request::Part { content, .. } | Request::Compare { content, .. } => {
                    vec![*content]
                }
                Request::Commit { changes } => changes.iter().filter_map(|c| c.action.content()).collect(),
                Request::Feed { .. } | Request::Folder { .. } | Request::Name { .. } => Vec::new(),
            };
            assert!(!contents.iter().any(|c| disk.is_at_risk(*c)), "sent content that is not synced: {request:?}");
        }
        for mut request in requests {
            // Over slow connections, parts are sent in pieces.
            if let Request::Part { content, offset, bytes } = &mut request
                && bytes.len() > 1
                && self.rng.percent(30)
            {
                let rest = bytes.split_off(1 + self.rng.below(bytes.len() - 1));
                let first = std::mem::replace(bytes, rest);
                let len = first.len() as u64;
                let piece = Request::Part { content: *content, offset: *offset, bytes: first };
                *offset += len;
                self.network.push(Message::ToServer(i, piece));
            }
            self.network.push(Message::ToServer(i, request));
        }
    }

    fn deliver(&mut self) {
        if self.network.is_empty() {
            return;
        }
        let at = self.rng.below(self.network.len());
        let mut message = self.network.swap_remove(at);
        if self.rng.percent(15) {
            self.log(|| format!("lost      {}", describe(&message)));
            self.stats.lost_messages += 1;
            return;
        }
        if self.rng.percent(10) {
            self.log(|| "the next message will arrive again".into());
            self.stats.repeated_messages += 1;
            self.network.push(match &message {
                Message::ToServer(i, r) => Message::ToServer(*i, r.clone()),
                Message::ToClient(i, r) => Message::ToClient(*i, r.clone()),
            });
        }
        if let Message::ToServer(_, Request::Part { bytes, .. }) = &mut message
            && self.rng.percent(3)
            && let Some(byte) = bytes.first_mut()
        {
            *byte ^= 1;
            self.stats.damaged_parts += 1;
            self.log(|| "the next message is damaged".into());
        }
        self.receive(message);
    }

    /// Like `deliver`, but never stops machine `i`, whose user is mid-edit.
    fn deliver_to_open(&mut self, i: usize) {
        let Some(at) = self.network.iter().position(|m| matches!(m, Message::ToClient(to, _) if *to == i)) else {
            return;
        };
        let message = self.network.swap_remove(at);
        self.log(|| format!("meanwhile {}", describe(&message)));
        let Message::ToClient(_, response) = message else { unreachable!() };
        let m = &mut self.machines[i];
        m.client.disk.disarm();
        m.client.handle(response).expect("no crash armed");
    }

    fn receive(&mut self, message: Message) {
        self.log(|| format!("arrives   {}", describe(&message)));
        match message {
            Message::ToServer(i, request) => {
                let access = self.machines[i].has_access;
                let deletes: Vec<ChangeId> = match &request {
                    Request::Commit { changes } => {
                        changes.iter().filter(|c| matches!(c.action, Action::Delete { .. })).map(|c| c.id).collect()
                    }
                    _ => Vec::new(),
                };
                match self.server.begin(access, self.machines[i].device, &request) {
                    Err(_) => return self.crash_server(),
                    Ok(work) => self.working.extend(work),
                }
                if self.patient || self.rng.percent(70) {
                    while !self.working.is_empty() {
                        self.work();
                    }
                }
                match ask(&mut self.server, access, self.machines[i].device, request) {
                    Err(_) => self.crash_server(),
                    Ok(server::Answer { content: None, .. }) => {}
                    Ok(server::Answer { content: Some(response), after }) => {
                        if let Response::Results(results) = &response {
                            for (id, outcome) in results {
                                match outcome {
                                    Outcome::Done(n) if deletes.contains(id) && !n.deleted => {
                                        self.stats.deletes_undone += 1;
                                    }
                                    Outcome::Refused(Refusal::UnknownNode) => {
                                        panic!("server was asked for an unknown node")
                                    }
                                    Outcome::Refused(_) => self.stats.refusals += 1,
                                    Outcome::Conflict { .. } => self.stats.conflict_copies += 1,
                                    Outcome::Merged(_) => self.stats.merges += 1,
                                    _ => {}
                                }
                            }
                        }
                        self.held.push((after, i, response));
                    }
                }
                self.answer();
                while self.patient && !self.held.is_empty() {
                    self.sync_server();
                }
            }
            Message::ToClient(i, response) => {
                let m = &mut self.machines[i];
                let handled = m.client.handle(response).and_then(|()| m.client.finish_recovery(&BTreeMap::new()));
                match handled {
                    Err(_) => self.crash_client(i, None),
                    Ok(done) => assert!(matches!(done, Recovered::Done(_)), "the server lacks nothing"),
                }
            }
        }
    }

    /// Sends what may be told by now.
    fn answer(&mut self) {
        let ready = |held: &mut (u64, usize, Response)| self.server.is_synced(held.0);
        self.network.extend(self.held.extract_if(.., ready).map(|(_, i, response)| Message::ToClient(i, response)));
    }

    /// Begins or ends syncing the server's database. What is stored in between
    /// has to wait for the next time.
    fn sync_server(&mut self) {
        let Some((commits, on_disk)) = self.syncing.take() else {
            self.syncing = Some((self.server.commits(), self.server.disk.commits()));
            return;
        };
        if self.server.disk.sync_first(on_disk).is_err() {
            return self.crash_server();
        }
        self.log(|| "server: earlier changes are durable".into());
        self.server.db_synced(commits);
        self.answer();
    }

    /// The server finishes something that others didn't have to wait for.
    fn work(&mut self) {
        let next = self.working.swap_remove(self.rng.below(self.working.len()));
        self.log(|| format!("server: has finished its work on {:?}", next.id.content));
        if work(&mut self.server, next).is_err() {
            self.crash_server();
        }
    }

    // ---- The end ----

    /// Everything works again; all changes must now reach everyone.
    fn settle(&mut self) {
        self.server.disk.disarm();
        self.patient = true;
        for m in &mut self.machines {
            m.client.disk.disarm();
            m.client.set_held(BTreeSet::new());
            m.has_access = true;
        }
        for i in 0..self.machines.len() {
            self.finish_saving(i);
        }
        for _ in 0..2_000 {
            while !self.network.is_empty() {
                let message = self.network.remove(0);
                self.receive(message);
            }
            let seq = self.server.state().seq;
            for m in &mut self.machines {
                m.client.retry().expect("no crash armed");
            }
            let done = |m: &Machine| {
                let state = m.client.state();
                state.records.is_empty() && state.listed && state.cursor == seq
            };
            if self.machines.iter().all(done) {
                return;
            }
            for i in 0..self.machines.len() {
                self.poll(i);
            }
        }
        let stuck: Vec<_> = self.machines.iter().map(|m| &m.client.state().records).collect();
        panic!("changes never finished: {stuck:#?}");
    }

    fn check(&mut self) {
        let tables = self.server.disk.lists();
        let live: Vec<&Node> = tables.nodes.values().filter(|n| !n.deleted && n.id != ROOT).collect();

        for hash in tables.history.values().filter_map(|(n, _)| n.content).collect::<BTreeSet<_>>() {
            let bytes = self.server.disk.peek(hash).expect("a version has lost its content");
            assert_eq!(Content::of(bytes), hash, "stored content is damaged");
        }
        self.past.insert(self.server.state().seq, tables.nodes.clone());
        for (seq, nodes) in &self.past {
            assert_eq!(tables.at(*seq), *nodes, "the history tells something else about change {seq}");
        }
        for n in &live {
            assert!(n.parent == ROOT || !tables.nodes[&n.parent].deleted, "{n:?} lies in a deleted folder");
            let (mut at, mut depth) = (n.id, 0);
            while at != ROOT {
                at = tables.nodes[&at].parent;
                depth += 1;
                assert!(depth <= tables.nodes.len(), "{n:?} lies in a loop");
            }
            if let Some(content) = n.content {
                assert!(self.written.contains(&content), "nobody wrote the content of {n:?}");
            }
        }

        let mut count: BTreeMap<Content, usize> = BTreeMap::new();
        live.iter().filter_map(|n| n.content).for_each(|h| *count.entry(h).or_insert(0) += 1);
        for (hash, given_up) in &self.saved {
            let copies = count.get(hash).copied().unwrap_or(0);
            assert!(copies > 0 || *given_up > 0, "saved content {hash:?} is lost");
            assert!(copies <= 1, "saved content {hash:?} exists {copies} times");
        }

        let trees: Vec<Tree> = self.machines.iter().map(|m| tree(&m.client)).collect();
        for t in &trees {
            assert_eq!(*t, trees[0], "clients disagree");
            assert_eq!(t.len(), live.len(), "client and server disagree");
        }
        if let Some(expected) = &self.expected {
            assert_eq!(*expected, trees[0], "result differs from what the user did");
        }
        let mut new = Machine::new(self.last_device + 1, 0, self.limits);
        let mut folders = vec![ROOT];
        while let Some(folder) = folders.pop() {
            assert_eq!(
                new.client.children(folder),
                Err(Error::NotLoaded(Unknown::Folder(folder))),
                "shown before it is known"
            );
            load(&mut self.server, &mut new, folder);
            let children = new.client.children(folder).expect("just loaded");
            folders.extend(children.iter().filter(|v| v.kind == Kind::Folder).map(|v| v.id));
        }
        assert_eq!(tree(&new.client), trees[0], "folders opened before the complete list differ");
        for m in &self.machines {
            assert!(m.client.state().trash.is_empty() || !m.client.is_durable(), "content is never cleaned up");
        }
    }
}

fn load(server: &mut Server<SimDisk<ServerTables>>, machine: &mut Machine, folder: NodeId) {
    while let Some(request) = machine.client.ask(&Unknown::Folder(folder)).pop() {
        let response = handle(server, true, machine.device, request).expect("no crash armed");
        machine.client.handle(response.expect("always answered")).expect("no crash armed");
    }
}

fn visible_files(client: &Client<SimDisk<ClientTables>>) -> BTreeSet<(NodeId, Content)> {
    let mut found = BTreeSet::new();
    let mut folders = vec![ROOT];
    while let Some(folder) = folders.pop() {
        for v in client.known_children(folder) {
            found.extend(v.content.map(|c| (v.id, c)));
            if v.kind == Kind::Folder {
                folders.push(v.id);
            }
        }
    }
    found
}
