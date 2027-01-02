//! Ordering, checking and recording changes on the server.
//!
//! Content is made durable first; one database transaction then makes the
//! change valid. Nobody hears of a change before that transaction is durable.
//!
//! Whatever takes long is done by the caller while other requests go on:
//! checking and copying content between [`Server::begin`] and
//! [`Server::finish`], and syncing the database before [`Server::db_synced`].

use crate::disk::{Done, Result, ServerDisk, ServerLists, Stopped};
use crate::parts::Hash;
use crate::places::Places;
use crate::protocol::{
    Action, Attributes, Change, ChangeId, Content, Envelope, Halt, Id, Kind, MAX_COMPARED, MAX_NAME, Node, NodeId,
    Outcome, Position, RECOVERED, ROOT, Refusal, Reply, Request, Response, Seq, is_valid_name,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

/// Enough for a client to go on; it asks again for the rest.
const MAX_OFFSETS: usize = 1_000;
/// The same for everything sent at once, or small requests could have answers
/// that don't fit into memory.
const MAX_ALL_OFFSETS: usize = 20_000;
/// 16 TB, the most that common file systems can store in one file.
const MAX_CONTENT: u64 = 1 << 44;

#[derive(Debug, Clone, Copy)]
pub struct Limits {
    pub part_size: u64,
    /// Nodes in one answer.
    pub feed_nodes: usize,
    /// Parts compared by one request.
    pub compare_parts: u64,
}

impl Default for Limits {
    fn default() -> Self {
        Self { part_size: 256 * 1024, feed_nodes: 10_000, compare_parts: MAX_COMPARED }
    }
}

/// The part of the server's database that is kept in memory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerState {
    pub seq: Seq,
    pub next_node: u32,
    /// The data folder each device was first used with.
    pub installations: BTreeMap<u32, Id>,
    /// Every start of the server and the last change before it.
    pub runs: BTreeMap<u32, (Id, Seq)>,
}

impl Default for ServerState {
    fn default() -> Self {
        Self { seq: 0, next_node: 1, installations: BTreeMap::new(), runs: BTreeMap::new() }
    }
}

fn root() -> Node {
    Node {
        id: ROOT,
        parent: ROOT,
        name: String::new(),
        kind: Kind::Folder,
        content: None,
        attributes: Attributes::default(),
        deleted: false,
        content_version: 0,
        place_version: 0,
        seq: 0,
    }
}

/// Where a change comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Origin {
    pub device: u32,
    /// When the server received it, in nanoseconds since 1970. Only `Node::seq`
    /// tells the order: clocks may be set back.
    pub time: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ServerWrite {
    Counters {
        seq: Seq,
        next_node: u32,
    },
    Node(Node),
    Content(Content),
    /// What a change has made of a file or folder. All of them are kept, so every
    /// earlier state of everything can be found out.
    History(Node, Origin),
    Applied(ChangeId, Outcome),
    Merged(NodeId, NodeId),
    Installation(u32, Id),
    Run(Position),
}

impl ServerState {
    /// Everything else is only in the lists.
    pub fn apply(&mut self, write: &ServerWrite) {
        match write {
            ServerWrite::Counters { seq, next_node } => {
                self.seq = *seq;
                self.next_node = *next_node;
            }
            ServerWrite::Installation(device, id) => {
                self.installations.insert(*device, *id);
            }
            ServerWrite::Run(start) => {
                self.runs.insert(start.run, (start.run_id, start.seq));
            }
            ServerWrite::Node(_)
            | ServerWrite::Content(_)
            | ServerWrite::History(..)
            | ServerWrite::Applied(..)
            | ServerWrite::Merged(..) => {}
        }
    }
}

#[derive(Default, PartialEq, Eq)]
enum Stage {
    #[default]
    Receiving,
    /// Nothing may be added meanwhile.
    Working {
        /// Results of other work are too late.
        number: u64,
        /// What `compared` is afterwards.
        compared: u64,
    },
    /// The disk has failed. The next request that needs this content is told.
    Failed,
}

#[derive(Default)]
struct Staged {
    /// Offsets.
    parts: BTreeSet<u64>,
    /// How much of other parts has arrived. Over slow connections they come in
    /// pieces, one after the other.
    begun: BTreeMap<u64, u64>,
    /// Up to this part, the client has sent the hashes.
    compared: u64,
    /// Some parts come from an older version.
    copied: bool,
    stage: Stage,
}

#[derive(Debug, Clone, Copy)]
pub struct WorkId {
    device: u32,
    pub content: Content,
    number: u64,
}

/// Must not be told before `db_synced` with at least `after`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Answer<T> {
    pub content: T,
    pub after: u64,
}

/// A transaction that a power cut may still undo.
struct Unsynced {
    commit: u64,
    /// The last change before it.
    before: Seq,
    /// Folders that looked different before, and all changed nodes.
    changed: BTreeSet<NodeId>,
    /// A device that is new since then.
    device: Option<u32>,
}

/// Has to be done, and its result passed to [`Server::finish`].
pub struct Work<J> {
    pub id: WorkId,
    pub job: J,
}

pub struct Server<D> {
    pub disk: D,
    state: ServerState,
    limits: Limits,
    run_id: Id,
    /// Received parts of uploads in progress. Losing them only costs time.
    /// Each device has its own, so none can spoil the upload of another.
    staged: BTreeMap<(u32, Content), Staged>,
    /// Checked and durable, but no change has used it yet.
    stored: BTreeSet<Content>,
    /// How much work was begun, also before `restart`.
    begun: u64,
    /// How many transactions there were, also before `restart`.
    commits: u64,
    unsynced: VecDeque<Unsynced>,
}

impl<D: ServerDisk> Server<D> {
    /// `run_id` must be new and random.
    pub fn start(disk: D, limits: Limits, run_id: Id) -> Result<Self> {
        let state = ServerState::default();
        let (staged, stored) = (BTreeMap::new(), BTreeSet::new());
        let unsynced = VecDeque::new();
        let mut server = Self { disk, state, limits, run_id, staged, stored, begun: 0, commits: 0, unsynced };
        server.restart()?;
        Ok(server)
    }

    /// Forgets everything that is not on the disk.
    pub fn restart(&mut self) -> Result<()> {
        self.state = self.disk.load()?;
        self.staged.clear();
        self.stored.clear();
        let last = self.state.runs.last_key_value();
        if last.is_none_or(|(_, (id, _))| *id != self.run_id) {
            let run = last.map_or(1, |(run, _)| run + 1);
            let write = ServerWrite::Run(Position { run, run_id: self.run_id, seq: self.state.seq });
            self.disk.commit(std::slice::from_ref(&write))?;
            self.state.apply(&write);
        }
        // The loaded state may still be waiting to reach the disk.
        self.disk.sync_db()?;
        self.unsynced.clear();
        Ok(())
    }

    /// How many transactions there were. Syncing the database now makes all of
    /// them durable.
    pub fn commits(&self) -> u64 {
        self.commits
    }

    /// The first so many transactions are durable.
    pub fn db_synced(&mut self, commits: u64) {
        while self.unsynced.pop_front_if(|u| u.commit <= commits).is_some() {}
    }

    /// Whether an answer may be told that has to wait for this.
    pub fn is_synced(&self, after: u64) -> bool {
        self.unsynced.front().is_none_or(|u| u.commit > after)
    }

    /// The last change that no power cut can undo.
    pub fn durable(&self) -> Seq {
        self.unsynced.front().map_or(self.state.seq, |u| u.before)
    }

    /// The run that made this change. Naming the current run instead would stop
    /// clients that a restored backup took nothing from.
    fn position(&self, seq: Seq) -> Position {
        let mut runs = self.state.runs.iter();
        let made_it = runs.clone().rfind(|(_, (_, start))| *start < seq).or_else(|| runs.next());
        let (run, (run_id, _)) = made_it.expect("every start adds a run");
        Position { run: *run, run_id: *run_id, seq }
    }

    /// Whether this server still knows everything it did up to there.
    fn has_passed(&self, position: Position) -> bool {
        let known = self.state.runs.get(&position.run).is_some_and(|(id, _)| *id == position.run_id);
        let end = self.state.runs.get(&position.run.saturating_add(1)).map_or(self.state.seq, |(_, start)| *start);
        known && position.seq <= end
    }

    pub fn state(&self) -> &ServerState {
        &self.state
    }

    /// The work that has to be done before `exchange` can do what
    /// this request asks for. If the request is handled earlier, the client is
    /// told that something is still missing, and asks again.
    pub fn begin(&mut self, may_write: bool, device: u32, request: &Request) -> Result<Vec<Work<D::Job>>> {
        if !may_write {
            return Ok(Vec::new());
        }
        match request {
            Request::Compare { content, node, first, hashes } => {
                Ok(self.compare(device, *content, *node, *first, hashes)?.into_iter().collect())
            }
            Request::Commit { changes } => {
                let contents: BTreeSet<Content> = changes.iter().filter_map(|c| c.action.content()).collect();
                let complete = |c: &Content| {
                    self.is_open(device, *c) && !self.is_stored(*c) && self.missing(device, *c, 1).is_empty()
                };
                let complete: Vec<Content> = contents.into_iter().filter(complete).collect();
                let check = |content| {
                    let job = self.disk.check_upload(device, content)?;
                    Ok(self.work(device, content, None, job))
                };
                complete.into_iter().map(check).collect()
            }
            Request::Feed { .. }
            | Request::Folder { .. }
            | Request::Name { .. }
            | Request::Offer { .. }
            | Request::Part { .. } => Ok(Vec::new()),
        }
    }

    /// Whether `begin` has begun work for this request that isn't finished.
    pub fn is_working(&self, device: u32, request: &Request) -> bool {
        let working = |content| {
            let staged = self.staged.get(&(device, content));
            staged.is_some_and(|s| matches!(s.stage, Stage::Working { .. }))
        };
        match request {
            Request::Compare { content, .. } => working(*content),
            Request::Commit { changes } => changes.iter().filter_map(|c| c.action.content()).any(working),
            Request::Feed { .. }
            | Request::Folder { .. }
            | Request::Name { .. }
            | Request::Offer { .. }
            | Request::Part { .. } => false,
        }
    }

    /// After `restart`, results may still arrive for uploads that it forgot.
    pub fn finish(&mut self, id: WorkId, done: Result<Done>) {
        if done == Ok(Done::Checked(true)) {
            self.stored.insert(id.content);
        }
        let key = (id.device, id.content);
        let Some(staged) = self.staged.get_mut(&key) else { return };
        let Stage::Working { number, compared } = staged.stage else { return };
        if number != id.number {
            return;
        }
        staged.stage = Stage::Receiving;
        match done {
            Ok(Done::Copied(parts)) => {
                staged.compared = compared;
                staged.copied |= !parts.is_empty();
                staged.parts.extend(parts.into_iter().map(|part| part * self.limits.part_size));
            }
            // The older version may be damaged. Comparing again could go on
            // forever, so now the client has to send everything.
            Ok(Done::Checked(false)) if staged.copied => {
                *staged = Staged { compared: u64::MAX, ..Staged::default() };
            }
            Ok(Done::Checked(_)) => {
                self.staged.remove(&key);
            }
            Err(Stopped) => staged.stage = Stage::Failed,
        }
    }

    /// Handles everything one authenticated device sent at once. `origin` names
    /// this device.
    pub fn exchange(
        &mut self,
        own_id: Id,
        may_write: bool,
        origin: Origin,
        envelope: Envelope,
    ) -> Result<Answer<Reply>> {
        let device = origin.device;
        if let Some(halt) = self.mismatch(own_id, device, &envelope) {
            return Ok(Answer { content: Reply::Halt(halt), after: 0 });
        }
        let mut after = 0;
        if !self.state.installations.contains_key(&device) {
            let write = ServerWrite::Installation(device, envelope.installation);
            self.write(&[write], BTreeSet::new(), Some(device))?;
            after = self.commits;
        }
        let mut responses = Vec::new();
        let mut offsets = MAX_ALL_OFFSETS;
        for request in envelope.requests {
            let answer = self.answer(may_write, origin, request, &mut offsets)?;
            after = after.max(answer.after);
            responses.extend(answer.content);
        }
        // By then, everything up to there is durable.
        let seq = if self.is_synced(after) { self.durable() } else { self.state.seq };
        let after = if self.is_synced(after) { 0 } else { self.commits };
        Ok(Answer { content: Reply::Ok { server: own_id, position: self.position(seq), responses }, after })
    }

    /// Both sides count on numbers never being used twice. After a reset or a
    /// restored backup that no longer holds, and a new change could be mistaken
    /// for an old one.
    fn mismatch(&self, own_id: Id, device: u32, envelope: &Envelope) -> Option<Halt> {
        if envelope.server.is_some_and(|id| id != own_id) {
            Some(Halt::OtherServer)
        } else if self.state.installations.get(&device).is_some_and(|id| *id != envelope.installation) {
            Some(Halt::OtherInstallation)
        } else if envelope.reached.is_some_and(|p| !self.has_passed(p)) {
            let start = |(run, (run_id, seq)): (&u32, &(Id, Seq))| Position { run: *run, run_id: *run_id, seq: *seq };
            Some(Halt::ServerIsOlder(self.state.runs.iter().map(start).collect()))
        } else if envelope.requests.iter().any(Self::is_in_order)
            && self.disk.lists().last_answer(device).is_some_and(|number| number >= envelope.next_change)
        {
            Some(Halt::ClientIsOlder)
        } else {
            None
        }
    }

    /// Clients send these one after the other. Everything else goes beside them, so
    /// changes may have overtaken it, and its `next_change` tells nothing.
    fn is_in_order(request: &Request) -> bool {
        match request {
            Request::Feed { .. } | Request::Commit { .. } => true,
            Request::Folder { .. }
            | Request::Name { .. }
            | Request::Offer { .. }
            | Request::Part { .. }
            | Request::Compare { .. } => false,
        }
    }

    /// `offsets` is how many may still be sent. One is always possible, because
    /// none would mean that the content is complete.
    fn answer(
        &mut self,
        may_write: bool,
        origin: Origin,
        request: Request,
        offsets: &mut usize,
    ) -> Result<Answer<Option<Response>>> {
        let device = origin.device;
        let at_once = |content| Answer { content, after: 0 };
        Ok(match request {
            Request::Feed { since } if since >= self.durable() && !self.is_new(device) => {
                at_once(Some(Response::Feed { since, upto: since, complete: true, nodes: Vec::new() }))
            }
            Request::Feed { since } => Answer { content: Some(self.feed(since)), after: self.commits },
            Request::Folder { folder, after } => {
                Answer { after: self.changed_by(folder), content: Some(self.folder(folder, after)) }
            }
            Request::Name { folder, name } => {
                Answer { after: self.changed_by(folder), content: Some(self.name(folder, name)) }
            }
            Request::Offer { content } if !may_write || content.size > MAX_CONTENT => {
                at_once(Some(Response::Denied { content }))
            }
            // Asking again after a power cut does no harm, so this can't be wrong.
            Request::Offer { content } => {
                let missing = self.missing(device, content, (*offsets).clamp(1, MAX_OFFSETS));
                *offsets = offsets.saturating_sub(missing.len());
                let compared = self.staged.get(&(device, content)).map_or(0, |s| s.compared);
                at_once(Some(Response::Missing { content, offsets: missing, compared }))
            }
            Request::Part { content, offset, bytes } => {
                if may_write {
                    self.receive(device, content, offset, &bytes)?;
                }
                at_once(None)
            }
            // Everything is done in `begin` and `finish`.
            Request::Compare { .. } => at_once(None),
            // Repeated changes may still wait for the disk, too.
            Request::Commit { changes } => {
                let results = self.commit(may_write, origin, changes)?;
                Answer { content: Some(Response::Results(results)), after: self.commits }
            }
        })
    }

    /// A device that was added again first has to know everything it did under
    /// its old number. That was before this, so it is durable no later.
    fn is_new(&self, device: u32) -> bool {
        self.unsynced.iter().any(|u| u.device == Some(device))
    }

    /// The last transaction that changed what is in this folder.
    fn changed_by(&self, folder: NodeId) -> u64 {
        self.unsynced.iter().rfind(|u| u.changed.contains(&folder)).map_or(0, |u| u.commit)
    }

    /// Nobody may hear of this before it is synced.
    fn write(&mut self, writes: &[ServerWrite], changed: BTreeSet<NodeId>, device: Option<u32>) -> Result<()> {
        let before = self.state.seq;
        self.disk.commit(writes)?;
        writes.iter().for_each(|write| self.state.apply(write));
        self.commits += 1;
        self.unsynced.push_back(Unsynced { commit: self.commits, before, changed, device });
        Ok(())
    }

    fn feed(&self, since: Seq) -> Response {
        let (nodes, complete) = self.page(|limit| self.disk.lists().changed(since, limit));
        let upto = if complete { self.state.seq } else { nodes.last().map_or(since, |n| n.seq) };
        Response::Feed { since, upto, complete, nodes }
    }

    fn folder(&self, folder: NodeId, after: String) -> Response {
        let (mut nodes, complete) = self.page(|limit| self.disk.lists().inside(folder, &after, limit));
        if after.is_empty() {
            // It may have been moved or deleted since the client heard of it.
            nodes.extend(self.disk.lists().node(folder));
        }
        Response::Folder { folder, after, complete, nodes }
    }

    fn name(&self, folder: NodeId, name: String) -> Response {
        let mut nodes = self.disk.lists().named(folder, &name);
        nodes.extend(self.disk.lists().node(folder));
        Response::Name { folder, name, nodes }
    }

    /// At most `feed_nodes`, and whether that is all.
    fn page(&self, read: impl Fn(usize) -> Vec<Node>) -> (Vec<Node>, bool) {
        let mut nodes = read(self.limits.feed_nodes + 1);
        let complete = nodes.len() <= self.limits.feed_nodes;
        nodes.truncate(self.limits.feed_nodes);
        (nodes, complete)
    }

    fn offsets(&self, size: u64) -> impl Iterator<Item = u64> {
        // Empty content still needs one (empty) part, so that it is offered.
        (0..size.max(1)).step_by(self.limits.part_size as usize)
    }

    fn is_stored(&self, content: Content) -> bool {
        self.stored.contains(&content) || self.disk.lists().has_content(content)
    }

    /// Whether something may be added to this upload.
    fn is_open(&self, device: u32, content: Content) -> bool {
        self.staged.get(&(device, content)).is_none_or(|s| s.stage == Stage::Receiving)
    }

    fn missing(&self, device: u32, content: Content, limit: usize) -> Vec<u64> {
        if self.is_stored(content) {
            return Vec::new();
        }
        let staged = self.staged.get(&(device, content));
        self.offsets(content.size).filter(|o| staged.is_none_or(|s| !s.parts.contains(o))).take(limit).collect()
    }

    fn receive(&mut self, device: u32, content: Content, offset: u64, bytes: &[u8]) -> Result<()> {
        let from = offset % self.limits.part_size;
        let part = offset - from;
        let whole = content.size.saturating_sub(part).min(self.limits.part_size);
        let end = from + bytes.len() as u64;
        let staged = self.staged.get(&(device, content));
        let arrived = staged.and_then(|s| s.begun.get(&part)).copied().unwrap_or(0);
        let in_range = offset == 0 || offset < content.size;
        if !in_range
            || content.size > MAX_CONTENT
            || end > whole
            // Something in between got lost. The client sends the part again.
            || from > arrived
            || !self.is_open(device, content)
            || self.is_stored(content)
        {
            return Ok(());
        }
        self.disk.put_part(device, content, offset, bytes)?;
        let staged = self.staged.entry((device, content)).or_default();
        if end == whole {
            staged.begun.remove(&part);
            staged.parts.insert(part);
        } else {
            staged.begun.insert(part, end.max(arrived));
        }
        Ok(())
    }

    /// Only for the next parts. What arrives twice or in another order is
    /// ignored, and the client asks how far it got.
    fn compare(
        &mut self,
        device: u32,
        content: Content,
        node: NodeId,
        first: u64,
        hashes: &[Hash],
    ) -> Result<Option<Work<D::Job>>> {
        let parts = content.size.div_ceil(self.limits.part_size);
        let end = first.saturating_add(hashes.len() as u64);
        let next = self.staged.get(&(device, content)).map_or(0, |s| s.compared);
        if content.size > MAX_CONTENT
            || first != next
            || end > parts
            || hashes.len() as u64 > self.limits.compare_parts
            || !self.is_open(device, content)
            || self.is_stored(content)
        {
            return Ok(None);
        }
        let Some(old) = self.disk.lists().node(node).and_then(|n| n.content) else {
            self.staged.entry((device, content)).or_default().compared = end;
            return Ok(None);
        };
        let job = self.disk.copy_parts(device, content, old, first, hashes.to_vec())?;
        Ok(Some(self.work(device, content, Some(end), job)))
    }

    /// `compared` is how far comparing got once this is done, if it changes.
    fn work(&mut self, device: u32, content: Content, compared: Option<u64>, job: D::Job) -> Work<D::Job> {
        self.begun += 1;
        let staged = self.staged.entry((device, content)).or_default();
        staged.stage = Stage::Working { number: self.begun, compared: compared.unwrap_or(staged.compared) };
        Work { id: WorkId { device, content, number: self.begun }, job }
    }

    /// Whether parts of an unfinished upload are kept.
    pub fn is_receiving(&self, device: u32, content: Content) -> bool {
        self.staged.get(&(device, content)).is_some_and(|s| !s.parts.is_empty() || !s.begun.is_empty())
    }

    fn commit(&mut self, may_write: bool, origin: Origin, changes: Vec<Change>) -> Result<Vec<(ChangeId, Outcome)>> {
        let device = origin.device;
        let mut results = Vec::with_capacity(changes.len());
        let mut runnable = Vec::new();
        let mut used = BTreeSet::new();
        let mut handled = BTreeSet::new();
        for change in changes {
            // The answer to a repeated change is not in the lists yet.
            if !handled.insert(change.id) {
                continue;
            }
            if !is_own(&change, device) {
                results.push((change.id, Outcome::Refused(Refusal::NoAccess)));
                continue;
            }
            // A repeated change gets the old answer, even if access has ended.
            if let Some(outcome) = self.disk.lists().answer(change.id) {
                results.push((change.id, outcome));
                continue;
            }
            if !may_write {
                results.push((change.id, Outcome::Refused(Refusal::NoAccess)));
                continue;
            }
            if let Some(content) = change.action.content()
                && !self.disk.lists().has_content(content)
            {
                if !self.stored.contains(&content) {
                    if self.staged.get(&(device, content)).is_some_and(|s| s.stage == Stage::Failed) {
                        return Err(Stopped);
                    }
                    results.push((change.id, Outcome::NeedContent));
                    continue;
                }
                used.insert(content);
            }
            runnable.push(change);
        }
        if runnable.is_empty() {
            return Ok(results);
        }
        let mut tx = Tx::new(self.disk.lists(), &self.state, device);
        let done = tx.run(runnable);
        let changed = tx.changed();
        let mut writes: Vec<ServerWrite> = used.iter().copied().map(ServerWrite::Content).collect();
        writes.extend(tx.finish(origin));
        for (id, outcome) in done {
            if !matches!(outcome, Outcome::Refused(_)) {
                writes.push(ServerWrite::Applied(id, outcome.clone()));
            }
            results.push((id, outcome));
        }
        self.write(&writes, changed, None)?;
        for content in &used {
            self.stored.remove(content);
        }
        Ok(results)
    }
}

/// One transaction: reads fall through to the lists, writes stay here.
struct Tx<'a, L> {
    lists: &'a L,
    device: u32,
    seq: Seq,
    next_node: u32,
    nodes: BTreeMap<NodeId, Node>,
    /// Where those of `nodes` are that are not deleted.
    places: Places,
    /// Everything that `nodes` has or had, in this order.
    history: Vec<Node>,
    merged: BTreeMap<NodeId, NodeId>,
    /// Nodes this batch is about to move or delete. Their old names are free,
    /// which makes swapping two names work.
    leaving: BTreeSet<NodeId>,
}

impl<'a, L: ServerLists> Tx<'a, L> {
    fn new(lists: &'a L, state: &ServerState, device: u32) -> Self {
        Self {
            lists,
            device,
            seq: state.seq,
            next_node: state.next_node,
            nodes: BTreeMap::new(),
            places: Places::default(),
            history: Vec::new(),
            merged: BTreeMap::new(),
            leaving: BTreeSet::new(),
        }
    }

    /// Everything that looks different now: nodes, and folders with other content.
    fn changed(&self) -> BTreeSet<NodeId> {
        let before = |n: &Node| self.lists.node(n.id).map_or(n.parent, |old| old.parent);
        self.nodes.values().flat_map(|n| [n.id, n.parent, before(n)]).collect()
    }

    fn finish(self, origin: Origin) -> Vec<ServerWrite> {
        let mut writes = vec![ServerWrite::Counters { seq: self.seq, next_node: self.next_node }];
        writes.extend(self.nodes.into_values().map(ServerWrite::Node));
        writes.extend(self.history.into_iter().map(|n| ServerWrite::History(n, origin)));
        writes.extend(self.merged.into_iter().map(|(from, to)| ServerWrite::Merged(from, to)));
        writes
    }

    fn resolve(&self, id: NodeId) -> NodeId {
        self.merged.get(&id).copied().or_else(|| self.lists.merged(id)).unwrap_or(id)
    }

    fn get(&self, id: NodeId) -> Option<Node> {
        if id == ROOT { Some(root()) } else { self.nodes.get(&id).cloned().or_else(|| self.lists.node(id)) }
    }

    /// Needs a new number each time, see `next_seq`.
    fn put(&mut self, mut node: Node) -> Node {
        node.seq = self.seq;
        self.history.push(node.clone());
        if let Some(old) = self.nodes.insert(node.id, node.clone()) {
            self.places.remove(old.parent, &old.name, old.id);
        }
        if !node.deleted {
            self.places.add(node.parent, &node.name, node.id);
        }
        node
    }

    fn next_seq(&mut self) -> Seq {
        self.seq += 1;
        self.seq
    }

    fn occupant(&self, parent: NodeId, name: &str, except: NodeId) -> Option<Node> {
        let stays = |n: &Node| n.id != except && !self.leaving.contains(&n.id);
        let new = self.places.named(parent, name).filter_map(|id| self.nodes.get(&id).cloned()).find(stays);
        new.or_else(|| {
            let old = self.lists.named(parent, name).into_iter();
            old.filter(|n| !self.nodes.contains_key(&n.id)).find(stays)
        })
    }

    fn is_filled(&self, folder: NodeId) -> bool {
        // Whatever else is inside was moved away or deleted in this batch.
        let enough = self.nodes.len() + 1;
        self.places.inside(folder).next().is_some()
            || self.lists.inside(folder, "", enough).iter().any(|n| !self.nodes.contains_key(&n.id))
    }

    fn free_name(&self, parent: NodeId, name: &str, id: NodeId) -> String {
        if self.occupant(parent, name, id).is_none() {
            return name.to_owned();
        }
        let (stem, ext) = match name.rfind('.') {
            Some(dot) if dot > 0 && name.len() - dot <= 32 => name.split_at(dot),
            _ => (name, ""),
        };
        // Leaves room for what is added below.
        let (stem, _) = stem.split_at(stem.floor_char_boundary(MAX_NAME - 32 - 48));
        (1..u32::MAX)
            .map(|n| match n {
                1 => format!("{stem} (conflict, device {}){ext}", self.device),
                n => format!("{stem} (conflict {n}, device {}){ext}", self.device),
            })
            .find(|candidate| self.occupant(parent, candidate, id).is_none())
            .expect("there is always a free number")
    }

    fn run(&mut self, changes: Vec<Change>) -> Vec<(ChangeId, Outcome)> {
        for change in &changes {
            let leaves = self.get(change.node).is_some_and(|n| match change.action {
                Action::Move { base, .. } => !n.deleted && n.place_version == base,
                Action::Delete { .. } => !n.deleted,
                Action::Create { .. } | Action::SetContent { .. } | Action::SetAttributes { .. } => false,
            });
            if leaves {
                self.leaving.insert(change.node);
            }
        }
        let mut done = Vec::with_capacity(changes.len());
        for change in changes {
            let (id, node) = (change.id, change.node);
            let outcome = self.one(change);
            if matches!(outcome, Outcome::Refused(_)) {
                self.stay(node);
            }
            done.push((id, outcome));
        }
        done
    }

    /// A node that was about to leave stays after all, but this batch may have
    /// given its name away.
    fn stay(&mut self, id: NodeId) {
        if self.leaving.remove(&id)
            && let Some(node) = self.get(id).filter(|n| !n.deleted)
        {
            let name = self.free_name(node.parent, &node.name, id);
            if name != node.name {
                let version = self.next_seq();
                self.put(Node { name, place_version: version, ..node });
            }
        }
    }

    fn one(&mut self, change: Change) -> Outcome {
        if let Action::Create { name, .. } | Action::Move { name, .. } = &change.action
            && !is_valid_name(name)
        {
            return Outcome::Refused(Refusal::InvalidName);
        }
        match change.action {
            Action::Create { parent, name, kind, content, attributes } => {
                self.create(change.node, parent, name, kind, content, attributes)
            }
            Action::SetContent { base, content, attributes } => {
                self.set_content(change.node, base, content, attributes)
            }
            Action::SetAttributes { base, attributes } => self.set_attributes(change.node, base, attributes),
            Action::Move { base, parent, name } => self.move_to(change.node, base, parent, name),
            Action::Delete { base } => self.delete(change.node, base),
        }
    }

    /// Something still needs this folder, so deleting it (and its parents) is undone.
    fn revive(&mut self, folder: NodeId) {
        let mut at = folder;
        while let Some(node) = self.get(at).filter(|n| n.deleted) {
            let version = self.next_seq();
            let name = self.free_name(node.parent, &node.name, node.id);
            at = node.parent;
            self.put(Node { deleted: false, name, place_version: version, ..node });
        }
    }

    fn create(
        &mut self,
        id: NodeId,
        parent: NodeId,
        name: String,
        kind: Kind,
        content: Option<Content>,
        attributes: Attributes,
    ) -> Outcome {
        let parent = self.resolve(parent);
        let fits = content.is_some() == (kind == Kind::File);
        // An ID is used once, even if the node became part of another one.
        let used = self.get(id).is_some() || self.resolve(id) != id;
        if !fits || used || self.get(parent).is_none_or(|p| p.kind != Kind::Folder) {
            return Outcome::Refused(Refusal::UnknownNode);
        }
        self.revive(parent);
        if let Some(existing) = self.occupant(parent, &name, id)
            && existing.kind == kind
            && existing.content == content
        {
            self.merged.insert(id, existing.id);
            // Only then, clients notice if a restored server has forgotten it.
            self.next_seq();
            return Outcome::Merged(existing);
        }
        let name = self.free_name(parent, &name, id);
        let version = self.next_seq();
        Outcome::Done(self.put(Node {
            id,
            parent,
            name,
            kind,
            content,
            attributes,
            deleted: false,
            content_version: version,
            place_version: version,
            seq: version,
        }))
    }

    fn set_attributes(&mut self, id: NodeId, base: Seq, attributes: Attributes) -> Outcome {
        let Some(node) = self.get(id).filter(|n| n.id != ROOT) else {
            return Outcome::Refused(Refusal::UnknownNode);
        };
        if node.deleted || node.content_version != base || node.attributes == attributes {
            return Outcome::Done(node);
        }
        self.next_seq();
        Outcome::Done(self.put(Node { attributes, ..node }))
    }

    fn set_content(&mut self, id: NodeId, base: Seq, content: Content, attributes: Attributes) -> Outcome {
        let Some(node) = self.get(id).filter(|n| n.kind == Kind::File) else {
            return Outcome::Refused(Refusal::UnknownNode);
        };
        if node.content == Some(content) && !node.deleted {
            return self.set_attributes(id, base, attributes);
        }
        if base == RECOVERED && self.had(id, content) {
            return Outcome::Done(node);
        }
        if node.content_version != base && !node.deleted {
            let copy = NodeId { device: 0, number: self.next_node };
            self.next_node += 1;
            let name = self.free_name(node.parent, &node.name, copy);
            let version = self.next_seq();
            let copy = self.put(Node {
                id: copy,
                name,
                content: Some(content),
                attributes,
                content_version: version,
                place_version: version,
                ..node.clone()
            });
            return Outcome::Conflict { original: node, copy };
        }
        // An edit wins over a delete.
        self.revive(node.parent);
        let version = self.next_seq();
        let name = if node.deleted { self.free_name(node.parent, &node.name, id) } else { node.name.clone() };
        let place_version = if node.deleted { version } else { node.place_version };
        Outcome::Done(self.put(Node {
            name,
            content: Some(content),
            attributes,
            deleted: false,
            content_version: version,
            place_version,
            ..node
        }))
    }

    /// Whether this is, or once was, the content of this file.
    fn had(&self, id: NodeId, content: Content) -> bool {
        self.lists.has_version(id, content) || self.history.iter().any(|n| (n.id, n.content) == (id, Some(content)))
    }

    fn inside(&self, id: NodeId, folder: NodeId) -> bool {
        let mut at = id;
        loop {
            if at == folder {
                return true;
            }
            if at == ROOT {
                return false;
            }
            at = self.get(at).map_or(ROOT, |n| n.parent);
        }
    }

    fn move_to(&mut self, id: NodeId, base: Seq, parent: NodeId, name: String) -> Outcome {
        let parent = self.resolve(parent);
        let Some(node) = self.get(id).filter(|n| n.id != ROOT) else {
            return Outcome::Refused(Refusal::UnknownNode);
        };
        if self.get(parent).is_none_or(|p| p.kind != Kind::Folder) {
            return Outcome::Refused(Refusal::UnknownNode);
        }
        if node.deleted || node.place_version != base {
            // Someone else moved or deleted it first.
            self.stay(id);
            return Outcome::Done(self.get(id).unwrap_or(node));
        }
        self.leaving.remove(&id);
        // Two moves elsewhere can turn a valid move into a loop; then it stays.
        let (parent, name) = if self.inside(parent, id) { (node.parent, node.name.clone()) } else { (parent, name) };
        self.revive(parent);
        let name = self.free_name(parent, &name, id);
        let version = self.next_seq();
        Outcome::Done(self.put(Node { parent, name, place_version: version, ..node }))
    }

    fn delete(&mut self, id: NodeId, base: Seq) -> Outcome {
        let Some(node) = self.get(id).filter(|n| n.id != ROOT) else {
            return Outcome::Refused(Refusal::UnknownNode);
        };
        let still_needed = match node.kind {
            Kind::File => node.content_version != base,
            Kind::Folder => self.is_filled(id),
        };
        self.leaving.remove(&id);
        if node.deleted {
            return Outcome::Done(node);
        }
        if still_needed {
            // It stays, but this batch may have given its name away.
            let name = self.free_name(node.parent, &node.name, id);
            if name == node.name {
                return Outcome::Done(node);
            }
            let version = self.next_seq();
            return Outcome::Done(self.put(Node { name, place_version: version, ..node }));
        }
        self.next_seq();
        Outcome::Done(self.put(Node { deleted: true, ..node }))
    }
}

/// Devices pick numbers for their changes and new nodes. Nobody may use those
/// of others or of the server, which could make it overwrite something.
fn is_own(change: &Change, device: u32) -> bool {
    let new = matches!(change.action, Action::Create { .. });
    change.id.device == device && (!new || change.node.device == device)
}
