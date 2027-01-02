//! Exact rules of the server that random sequences rarely or never reach.

use holdall_core::disk::{Database, Done, ServerLists, Stopped};
use holdall_core::parts::leaf;
use holdall_core::protocol::*;
use holdall_core::server::{Origin, Server, Work};
use holdall_simulator::{Job, PART, SERVER_LIMITS, ServerTables, SimDisk, ask, handle, work};

const SERVER: Id = [9; 16];
const CLIENT: Id = [1, 0, 0, 0, 1, 0, 0, 0, 1, 0, 0, 0, 1, 0, 0, 0];
const RUN: Id = [5; 16];
const ATTRIBUTES: Attributes = Attributes { modified: 5, executable: true };
const BY_ONE: Origin = Origin { device: 1, time: 77 };

struct World {
    server: Server<SimDisk<ServerTables>>,
    changes: u64,
}

impl World {
    fn new() -> Self {
        Self { server: Server::start(SimDisk::default(), SERVER_LIMITS, RUN).unwrap(), changes: 0 }
    }

    fn handle(&mut self, request: Request) -> Option<Response> {
        handle(&mut self.server, true, 1, request).unwrap()
    }

    fn missing(&mut self, content: Content) -> Vec<u64> {
        match self.handle(Request::Offer { content }) {
            Some(Response::Missing { offsets, .. }) => offsets,
            other => panic!("unexpected {other:?}"),
        }
    }

    fn part(&mut self, content: Content, offset: u64, bytes: &[u8]) {
        assert_eq!(self.handle(Request::Part { content, offset, bytes: bytes.into() }), None);
    }

    fn upload(&mut self, text: &str) -> Content {
        let content = Content::of(text.as_bytes());
        for offset in self.missing(content) {
            let end = (offset + PART).min(content.size);
            self.part(content, offset, &text.as_bytes()[offset as usize..end as usize]);
        }
        content
    }

    fn change(&mut self, node: NodeId, action: Action) -> Outcome {
        self.changes += 1;
        let id = ChangeId { device: 1, number: self.changes };
        let changes = vec![Change { id, node, action }];
        match self.handle(Request::Commit { changes }) {
            Some(Response::Results(mut results)) => results.remove(0).1,
            other => panic!("unexpected {other:?}"),
        }
    }

    fn done(&mut self, node: NodeId, action: Action) -> Node {
        match self.change(node, action) {
            Outcome::Done(node) => node,
            other => panic!("unexpected {other:?}"),
        }
    }

    fn file(&mut self, number: u32, parent: NodeId, name: &str, text: &str) -> Node {
        let content = Some(self.upload(text));
        let action = Action::Create { parent, name: name.into(), kind: Kind::File, content, attributes: ATTRIBUTES };
        self.done(id(number), action)
    }

    fn folder(&mut self, number: u32, parent: NodeId, name: &str) -> Node {
        let kind = Kind::Folder;
        self.done(id(number), Action::Create { parent, name: name.into(), kind, content: None, attributes: ATTRIBUTES })
    }

    fn node(&self, id: NodeId) -> Node {
        self.server.disk.lists().node(id).unwrap()
    }
}

fn id(number: u32) -> NodeId {
    NodeId { device: 1, number }
}

#[test]
fn only_fitting_parts_of_an_upload_count() {
    let mut world = World::new();
    let text = "0123456789ab";
    let content = Content::of(text.as_bytes());
    assert_eq!(world.missing(content), [0, 5, 10]);
    world.part(content, 0, b"0123");
    world.part(content, 0, b"012345");
    world.part(content, 1, b"12345");
    world.part(content, 10, b"ab\0");
    world.part(content, 15, b"");
    assert_eq!(world.missing(content), [0, 5, 10], "wrong parts were accepted");
    world.part(content, 10, b"ab");
    world.part(content, 0, b"01234");
    assert_eq!(world.missing(content), [5]);
    let create = Action::Create {
        parent: ROOT,
        name: "a".into(),
        kind: Kind::File,
        content: Some(content),
        attributes: ATTRIBUTES,
    };
    assert_eq!(world.change(id(1), create.clone()), Outcome::NeedContent);
    world.part(content, 5, b"56789");
    assert_eq!(world.missing(content), [0u64; 0]);
    assert!(matches!(world.change(id(1), create), Outcome::Done(_)));

    let even = Content::of(b"0123456789");
    world.part(even, 10, b"");
    assert!(!world.server.is_receiving(1, even), "there is nothing after the end");
    world.part(even, 5, b"56789");
    assert!(world.server.is_receiving(1, even));

    let empty = Content::of(b"");
    assert_eq!(world.missing(empty), [0]);
    world.part(empty, 5, b"");
    assert_eq!(world.missing(empty), [0], "there is only one part");
    world.part(empty, 0, b"");
    assert_eq!(world.missing(empty), [0u64; 0]);
}

impl World {
    /// Offsets of missing parts, and how far comparing got.
    fn progress(&mut self, content: Content) -> (Vec<u64>, u64) {
        match self.handle(Request::Offer { content }) {
            Some(Response::Missing { offsets, compared, .. }) => (offsets, compared),
            other => panic!("unexpected {other:?}"),
        }
    }

    fn compare(&mut self, node: NodeId, text: &str, first: usize, count: usize) {
        let parts = (0..).zip(text.as_bytes().chunks(PART as usize)).skip(first).take(count);
        let hashes = parts.map(|(part, bytes)| leaf(part, bytes)).collect();
        let content = Content::of(text.as_bytes());
        assert_eq!(self.handle(Request::Compare { content, node, first: first as u64, hashes }), None);
    }
}

fn set(base: &Node, text: &str) -> Action {
    Action::SetContent { base: base.content_version, content: Content::of(text.as_bytes()), attributes: ATTRIBUTES }
}

#[test]
fn only_changed_parts_are_missing() {
    let mut world = World::new();
    let old = world.file(1, ROOT, "a", "aaaaabbbbbcccccdd");
    // The second part is new, and the last one has got longer.
    let text = "aaaaaBbbbbcccccddd";
    let content = Content::of(text.as_bytes());
    let all = vec![0, 5, 10, 15];
    let nothing = (all.clone(), 0);

    world.compare(old.id, text, 1, 2);
    assert_eq!(world.progress(content), nothing, "the first part was skipped");
    world.compare(old.id, text, 0, 3);
    assert_eq!(world.progress(content), nothing, "more than allowed at once");
    let request = Request::Compare { content, node: old.id, first: 0, hashes: vec![leaf(0, b"aaaaa")] };
    assert_eq!(handle(&mut world.server, false, 1, request).unwrap(), None);
    assert_eq!(world.progress(content), nothing, "compared without access");

    world.compare(old.id, text, 0, 2);
    assert_eq!(world.progress(content), (vec![5, 10, 15], 2));
    world.compare(old.id, text, 0, 2);
    assert_eq!(world.progress(content), (vec![5, 10, 15], 2), "a repeated message counted");
    world.compare(old.id, text, 2, 2);
    assert_eq!(world.progress(content), (vec![5, 15], 4));
    let request = Request::Compare { content, node: old.id, first: 4, hashes: vec![[0; 32]] };
    world.handle(request);
    assert_eq!(world.progress(content).1, 4, "there is nothing after the end");
    world.part(content, 5, b"Bbbbb");
    assert_eq!(world.change(old.id, set(&old, text)), Outcome::NeedContent);
    world.part(content, 15, b"ddd");
    assert_eq!(world.done(old.id, set(&old, text)).content, Some(content));
    assert_eq!(world.server.disk.peek(content), Some(text.as_bytes()));
}

#[test]
fn unknown_files_have_no_parts_in_common() {
    let mut world = World::new();
    let folder = world.folder(1, ROOT, "folder");
    let content = Content::of(b"aaaaabbbbb");
    for node in [folder.id, id(7)] {
        world.compare(node, "aaaaabbbbb", 0, 1);
    }
    // The client goes on and sends everything.
    assert_eq!(world.progress(content), (vec![0, 5], 1));
    assert!(!world.server.is_receiving(1, content));
}

/// Otherwise the client would compare with the damaged version forever.
#[test]
fn a_damaged_old_version_does_not_stop_new_ones() {
    let mut world = World::new();
    let old = world.file(1, ROOT, "a", "aaaaabbbbb");
    world.server.disk.damage(old.content.unwrap());
    let text = "aaaaaBBBBB";
    let content = Content::of(text.as_bytes());
    world.compare(old.id, text, 0, 2);
    assert_eq!(world.progress(content), (vec![5], 2));
    world.part(content, 5, b"BBBBB");
    assert_eq!(world.change(old.id, set(&old, text)), Outcome::NeedContent, "damaged content became a version");

    let (missing, compared) = world.progress(content);
    assert_eq!(missing, [0, 5]);
    assert!(compared > 2, "the client would compare again");
    world.compare(old.id, text, 0, 2);
    assert_eq!(world.progress(content).0, [0, 5], "took over damaged parts again");
    world.upload(text);
    assert_eq!(world.done(old.id, set(&old, text)).content, Some(content));

    // Damage on the way tells nothing about the old version.
    let other = Content::of(b"0123456789");
    world.part(other, 0, b"01234");
    world.part(other, 5, b"wrong");
    let create = Action::Create {
        parent: ROOT,
        name: "b".into(),
        kind: Kind::File,
        content: Some(other),
        attributes: ATTRIBUTES,
    };
    assert_eq!(world.change(id(2), create), Outcome::NeedContent);
    assert_eq!(world.progress(other), (vec![0, 5], 0));
}

#[test]
fn uploads_are_refused_without_access_or_above_the_limit() {
    let mut world = World::new();
    let largest = Content { hash: [0; 32], size: 1 << 44 };
    let too_large = Content { size: largest.size + 1, ..largest };
    assert_eq!(world.missing(largest).len(), 1_000);
    assert_eq!(world.handle(Request::Offer { content: too_large }), Some(Response::Denied { content: too_large }));
    let offer = |content| Request::Offer { content };
    let denied = handle(&mut world.server, false, 1, offer(largest)).unwrap();
    assert_eq!(denied, Some(Response::Denied { content: largest }));
    // The part would fit, only the content is too large.
    world.part(too_large, 0, b"01234");
    world.part(largest, 0, b"01234");

    // The same if the server has a part of it already.
    let old = world.file(1, ROOT, "a", "aaaaabbbbb");
    let compare = |content| Request::Compare { content, node: old.id, first: 0, hashes: vec![leaf(0, b"aaaaa")] };
    world.handle(compare(too_large));
    assert_eq!(world.server.disk.copied_parts, 0);
    world.handle(compare(Content { hash: [1; 32], ..largest }));
    assert_eq!(world.server.disk.copied_parts, 1);
    assert_eq!(world.missing(largest)[0], PART);
    assert!(!world.server.is_receiving(1, too_large), "stored a part of something that is refused");
}

/// Also of what happens to others along the way, and of every step in one request.
#[test]
fn every_change_is_remembered_with_its_origin() {
    let mut world = World::new();
    let [folder, file, other] = [1, 2, 3].map(|number| NodeId { device: 1, number });
    let [old, new] = ["old", "new"].map(|text| world.upload(text));
    let theirs = Content::of(b"theirs");
    let attributes = ATTRIBUTES;
    let create = |parent, name: &str, content: Option<Content>| {
        let kind = if content.is_some() { Kind::File } else { Kind::Folder };
        Action::Create { parent, name: name.into(), kind, content, attributes }
    };
    world.done(folder, create(ROOT, "folder", None));
    world.done(file, create(folder, "file", Some(old)));
    let changes = [
        Action::SetContent { base: 2, content: new, attributes },
        Action::Move { base: 2, parent: ROOT, name: "moved".into() },
        Action::SetAttributes { base: 3, attributes: Attributes::default() },
        Action::Delete { base: 3 },
    ];
    let change = |device, number, node, action| Change { id: ChangeId { device, number }, node, action };
    let changes = (10..).zip(changes).map(|(n, action)| change(1, n, file, action)).collect();
    world.handle(Request::Commit { changes });
    world.changes = 20;
    world.done(folder, Action::Delete { base: 1 });

    // Someone else saves the deleted file, and something into the deleted folder.
    let content = theirs;
    let changes = vec![
        change(2, 1, file, Action::SetContent { base: 2, content, attributes }),
        change(2, 2, NodeId { device: 2, number: 1 }, create(folder, "theirs", Some(theirs))),
    ];
    let parts = [(0, "their"), (5, "s")];
    let parts = parts.map(|(offset, bytes)| Request::Part { content, offset, bytes: bytes.into() });
    for request in parts.into_iter().chain([Request::Commit { changes }]) {
        handle(&mut world.server, true, 2, request).unwrap();
    }
    world.done(other, create(ROOT, "last", Some(old)));

    let lists = world.server.disk.lists();
    let states = lists.history.iter().map(|(seq, (n, origin))| {
        assert_eq!((*seq, origin.time), (n.seq, i64::from(origin.device)), "the time of this device");
        let text = n
            .content
            .map_or("", |c| ["old", "new", "theirs"][[old, new, theirs].iter().position(|x| *x == c).unwrap()]);
        let parent = if n.parent == ROOT { "" } else { "folder/" };
        let gone = if n.deleted { " deleted" } else { "" };
        format!("{seq}: {} {parent}{} {text}{gone}", origin.device, n.name)
    });
    let expected = [
        "1: 1 folder ",
        "2: 1 folder/file old",
        "3: 1 folder/file new",
        "4: 1 moved new",
        "5: 1 moved new",
        "6: 1 moved new deleted",
        "7: 1 folder  deleted",
        "8: 2 moved theirs",
        "9: 2 folder ",
        "10: 2 folder/theirs theirs",
        "11: 1 last old",
    ];
    assert_eq!(states.collect::<Vec<_>>(), expected);
    assert_eq!(lists.history[&5].0.attributes, Attributes::default());
    assert_eq!(lists.at(11), lists.nodes);
}

#[test]
fn sides_that_do_not_fit_together_stop() {
    let mut world = World::new();
    world.file(1, ROOT, "a", "a");
    let seq = world.server.state().seq;
    let feed = || Request::Feed { since: 0 };
    let mut ask = |server, installation, seq, next_change, request: Request| {
        let reached = Some(Position { run: 1, run_id: RUN, seq });
        let envelope = Envelope { installation, server, reached, next_change, requests: vec![request] };
        match world.server.exchange(SERVER, true, BY_ONE, envelope).unwrap().content {
            Reply::Ok { server, .. } => {
                assert_eq!(server, SERVER);
                None
            }
            Reply::Halt(halt) => Some(halt),
        }
    };
    let next = 2;
    // The first contact binds the device to this data folder.
    assert_eq!(ask(None, CLIENT, seq, next, feed()), None);
    assert_eq!(ask(None, [2; 16], seq, next, feed()), Some(Halt::OtherInstallation));
    assert_eq!(ask(Some(SERVER), CLIENT, seq, next, feed()), None);
    assert_eq!(ask(Some([8; 16]), CLIENT, seq, next, feed()), Some(Halt::OtherServer));
    assert_eq!(ask(Some(SERVER), CLIENT, seq - 1, next, feed()), None);
    assert_eq!(
        ask(Some(SERVER), CLIENT, seq + 1, next, feed()),
        Some(Halt::ServerIsOlder(vec![Position { run: 1, run_id: RUN, seq: 0 }]))
    );
    assert_eq!(ask(Some(SERVER), CLIENT, seq, next - 1, feed()), Some(Halt::ClientIsOlder));
    let commit = Request::Commit { changes: Vec::new() };
    assert_eq!(ask(Some(SERVER), CLIENT, seq, next - 1, commit), Some(Halt::ClientIsOlder));

    // Sent beside the changes, so the last one may have overtaken these.
    let content = Content::of(b"text");
    for request in [
        Request::Folder { folder: ROOT, after: String::new() },
        Request::Name { folder: ROOT, name: "a".into() },
        Request::Offer { content },
        Request::Part { content, offset: 0, bytes: b"text".into() },
        Request::Compare { content, node: ROOT, first: 0, hashes: Vec::new() },
    ] {
        assert_eq!(ask(Some(SERVER), CLIENT, seq, next - 1, request.clone()), None, "{request:?}");
        assert_eq!(ask(Some([8; 16]), CLIENT, seq, next - 1, request), Some(Halt::OtherServer));
    }
    assert_eq!(ask(Some(SERVER), CLIENT, seq, next + 1, feed()), None);
}

#[test]
fn conflict_names_keep_the_ending() {
    let long = format!("a.{}", "x".repeat(31));
    let longer = format!("a.{}", "x".repeat(32));
    let cases = [
        ("a.txt", "a (conflict, device 1).txt".to_owned()),
        ("a.tar.gz", "a.tar (conflict, device 1).gz".to_owned()),
        ("a", "a (conflict, device 1)".to_owned()),
        (".hidden", ".hidden (conflict, device 1)".to_owned()),
        (&long, format!("a (conflict, device 1).{}", "x".repeat(31))),
        (&longer, format!("{longer} (conflict, device 1)")),
    ];
    for (name, expected) in cases {
        let mut world = World::new();
        world.file(1, ROOT, name, "one");
        assert_eq!(world.file(2, ROOT, name, "two").name, expected);
        assert!(world.file(3, ROOT, name, "three").name.contains("(conflict 2, device 1)"));
    }
}

/// Moves are only applied to the place their sender knew. That only works if
/// every new place has a new version, whatever the reason.
#[test]
fn every_new_place_has_a_new_version() {
    let mut world = World::new();
    let old = world.file(1, ROOT, "a", "one");
    let moved = world.done(id(1), Action::Move { base: old.place_version, parent: ROOT, name: "b".into() });
    assert!(moved.place_version > old.place_version);
    let late = world.done(id(1), Action::Move { base: old.place_version, parent: ROOT, name: "c".into() });
    assert_eq!(late, moved, "an outdated move was applied");

    // A conflict copy is new.
    let content = world.upload("two");
    let set = Action::SetContent { base: moved.content_version - 1, content, attributes: Attributes::default() };
    let Outcome::Conflict { original, copy } = world.change(id(1), set) else { panic!("no conflict") };
    assert_eq!(original, moved);
    assert_eq!((copy.content_version, copy.place_version), (copy.seq, copy.seq));
    assert_eq!((copy.content, copy.attributes), (Some(content), Attributes::default()));

    // Folders and files that come back.
    let folder = world.folder(2, ROOT, "folder");
    assert!(world.done(id(2), Action::Delete { base: folder.content_version }).deleted);
    let inside = world.file(3, id(2), "inside", "three");
    let back = world.node(id(2));
    assert!(!back.deleted && back.place_version > folder.place_version);

    assert!(world.done(id(3), Action::Delete { base: inside.content_version }).deleted);
    let moving = Action::Move { base: inside.place_version, parent: ROOT, name: "moved".into() };
    assert!(world.done(id(3), moving).deleted, "a move must not bring back a deleted file");
    let content = world.upload("four");
    let edit = Action::SetContent { base: inside.content_version, content, attributes: ATTRIBUTES };
    let edited = world.done(id(3), edit);
    assert!(!edited.deleted && edited.place_version > inside.place_version);
}

#[test]
fn deleted_and_changed_files_ignore_old_attributes() {
    let mut world = World::new();
    let old = world.file(1, ROOT, "a", "one");
    let other = Attributes { modified: 77, executable: false };
    let content = world.upload("two");
    let new = world.done(id(1), Action::SetContent { base: old.content_version, content, attributes: ATTRIBUTES });
    let late = Action::SetAttributes { base: old.content_version, attributes: other };
    assert_eq!(world.done(id(1), late), new, "attributes of the old content were applied");
    let fitting = Action::SetAttributes { base: new.content_version, attributes: other };
    assert_eq!(world.done(id(1), fitting.clone()).attributes, other);
    let seq = world.server.state().seq;
    assert_eq!(world.done(id(1), fitting).seq, seq, "nothing changed, so nobody has to hear of it");

    let deleted = world.done(id(1), Action::Delete { base: new.content_version });
    assert!(deleted.deleted);
    let base = new.content_version;
    assert_eq!(world.done(id(1), Action::SetAttributes { base, attributes: ATTRIBUTES }), deleted);
    // The same content again is still an edit, and an edit wins over a delete.
    let back = world.done(id(1), Action::SetContent { base, content, attributes: ATTRIBUTES });
    assert!(!back.deleted);
}

#[test]
fn only_the_same_things_are_merged() {
    let mut world = World::new();
    let folder = world.folder(1, ROOT, "x");
    let create =
        |kind, content| Action::Create { parent: ROOT, name: "x".into(), kind, content, attributes: ATTRIBUTES };
    let before = world.server.state().seq;
    assert_eq!(world.change(id(2), create(Kind::Folder, None)), Outcome::Merged(folder));
    assert!(world.server.state().seq > before, "a restore that forgets this couldn't be noticed");
    // The merged ID stays used.
    assert_eq!(world.change(id(2), create(Kind::Folder, None)), Outcome::Refused(Refusal::UnknownNode));
    let content = world.upload("x");
    assert_ne!(world.done(id(3), create(Kind::File, Some(content))).name, "x");
}

#[test]
fn a_repeated_change_in_one_batch_counts_once() {
    let mut world = World::new();
    let change = |number, name: &str| Change {
        id: ChangeId { device: 1, number: 1 },
        node: id(number),
        action: Action::Create {
            parent: ROOT,
            name: name.into(),
            kind: Kind::Folder,
            content: None,
            attributes: ATTRIBUTES,
        },
    };
    let results = world.handle(Request::Commit { changes: vec![change(1, "a"), change(2, "b")] });
    assert!(matches!(results, Some(Response::Results(r)) if r.len() == 1));
    assert!(world.server.disk.lists().node(id(2)).is_none(), "one change was applied twice");
}

#[test]
fn a_device_cannot_spoil_the_upload_of_another() {
    let mut world = World::new();
    let content = Content::of(b"0123456789");
    world.part(content, 0, b"01234");
    let wrong = Request::Part { content, offset: 0, bytes: b"wrong".into() };
    assert_eq!(handle(&mut world.server, true, 2, wrong).unwrap(), None);
    world.part(content, 5, b"56789");
    let set = Action::Create {
        parent: ROOT,
        name: "a".into(),
        kind: Kind::File,
        content: Some(content),
        attributes: ATTRIBUTES,
    };
    world.done(id(1), set);
}

#[test]
fn many_offers_have_a_small_answer() {
    let mut world = World::new();
    let offer = |n: u8| Request::Offer { content: Content { hash: [n; 32], size: 1 << 44 } };
    let requests = (0..100).map(offer).collect();
    let envelope = Envelope { installation: CLIENT, server: None, reached: None, next_change: 1, requests };
    let Reply::Ok { responses, .. } = world.server.exchange(SERVER, true, BY_ONE, envelope).unwrap().content else {
        panic!()
    };
    let count = |r: &Response| match r {
        Response::Missing { offsets, .. } => offsets.len(),
        other => panic!("unexpected {other:?}"),
    };
    let counts: Vec<usize> = responses.iter().map(count).collect();
    assert_eq!(counts.len(), 100);
    assert!(counts.iter().all(|n| *n > 0), "incomplete content was called complete");
    assert!(counts.iter().sum::<usize>() < 20_100);
}

#[test]
fn a_name_is_free_after_two_moves_at_once() {
    let mut world = World::new();
    let node = world.folder(1, ROOT, "a");
    let to = |base, name: &str| Action::Move { base, parent: ROOT, name: name.into() };
    let new =
        Action::Create { parent: ROOT, name: "b".into(), kind: Kind::Folder, content: None, attributes: ATTRIBUTES };
    let actions = [(id(1), to(node.place_version, "b")), (id(1), to(node.place_version + 1, "c")), (id(2), new)];
    let change = |(number, (node, action))| Change { id: ChangeId { device: 1, number }, node, action };
    let changes = (100..).zip(actions).map(change).collect();
    world.handle(Request::Commit { changes });
    assert_eq!(world.node(id(1)).name, "c");
    assert_eq!(world.node(id(2)).name, "b", "the name in between still counts as taken");
}

/// Only a manipulated client moves a file twice at once. The name counts as free
/// because of the second move, but the first one already leaves the file there.
#[test]
fn a_file_that_stays_after_all_shares_its_name_with_nobody() {
    let mut world = World::new();
    let file = world.file(1, ROOT, "a", "old");
    let content = world.upload("new");
    let actions = [
        Action::SetContent { base: 0, content, attributes: ATTRIBUTES },
        Action::Move { base: 0, parent: ROOT, name: "b".into() },
        Action::Move { base: file.place_version, parent: id(9), name: "c".into() },
    ];
    let change = |(number, action)| Change { id: ChangeId { device: 1, number }, node: id(1), action };
    world.handle(Request::Commit { changes: (100..).zip(actions).map(change).collect() });
    let nodes = &world.server.disk.lists().nodes;
    let names: Vec<&str> = nodes.values().filter(|n| n.id != ROOT).map(|n| n.name.as_str()).collect();
    assert_eq!(names.len(), 2, "both versions stay");
    assert_ne!(names[0], names[1]);
}

impl World {
    fn begin(&mut self, device: u32, request: &Request) -> Vec<Work<Job>> {
        self.server.begin(true, device, request).unwrap()
    }

    /// Without doing any work.
    fn answer(&mut self, device: u32, request: &Request) -> Result<Option<Response>, Stopped> {
        ask(&mut self.server, true, device, request.clone()).map(|answer| answer.content)
    }
}

fn create(device: u32, name: &str, content: Content) -> Request {
    let (kind, content) = (Kind::File, Some(content));
    let action = Action::Create { parent: ROOT, name: name.into(), kind, content, attributes: ATTRIBUTES };
    let id = ChangeId { device, number: 1_000 };
    Request::Commit { changes: vec![Change { id, node: NodeId { device, number: 1_000 }, action }] }
}

fn outcome(answer: Option<Response>) -> Outcome {
    match answer {
        Some(Response::Results(mut results)) => results.remove(0).1,
        other => panic!("unexpected {other:?}"),
    }
}

#[test]
fn parts_arrive_in_pieces_over_slow_connections() {
    let mut world = World::new();
    let content = Content::of(b"0123456789");
    world.part(content, 5, b"56");
    assert!(world.server.is_receiving(1, content));
    world.part(content, 0, b"12");
    world.part(content, 3, b"34");
    assert_eq!(world.missing(content), [0, 5], "something is missing in between");
    world.part(content, 0, b"012");
    // Repeated ones change nothing.
    world.part(content, 0, b"0");
    world.part(content, 2, b"2");
    assert_eq!(world.missing(content), [0, 5]);
    world.part(content, 3, b"345");
    assert_eq!(world.missing(content), [0, 5], "only within one part");
    world.part(content, 3, b"34");
    world.part(content, 7, b"789");
    assert_eq!(world.missing(content), [0u64; 0]);
    let commit = create(1, "a", content);
    let begun = world.begin(1, &commit);
    begun.into_iter().for_each(|one| work(&mut world.server, one).unwrap());
    assert!(matches!(outcome(world.answer(1, &commit).unwrap()), Outcome::Done(_)));
}

#[test]
fn others_go_on_while_content_is_checked() {
    let mut world = World::new();
    let text = "0123456789";
    let content = world.upload(text);
    let other = Content::of(b"other");
    let commit = create(1, "a", content);
    let offer = Request::Offer { content };
    assert!(!world.server.is_working(1, &commit));
    let mut begun = world.begin(1, &commit);
    assert_eq!(begun.len(), 1);
    assert!(world.server.is_working(1, &commit) && !world.server.is_working(1, &offer));
    assert!(!world.server.is_working(2, &commit) && !world.server.is_working(1, &create(1, "b", other)));

    // Nothing becomes valid before it is checked, and nobody checks it twice.
    assert!(world.begin(1, &commit).is_empty());
    assert_eq!(outcome(world.answer(1, &commit).unwrap()), Outcome::NeedContent);
    assert_eq!(world.missing(content), [0u64; 0], "the client would send it again");
    world.part(content, 0, b"01234");
    assert!(world.begin(2, &commit).is_empty(), "used what another device has sent");

    // Other devices send the same.
    for (offset, bytes) in [(0, b"01234"), (5, b"56789")] {
        world.answer(2, &Request::Part { content, offset, bytes: bytes.into() }).unwrap();
        world.answer(3, &Request::Part { content, offset, bytes: bytes.into() }).unwrap();
    }
    let second = create(2, "b", content);
    begun.extend(world.begin(2, &second));
    assert_eq!(begun.len(), 2);
    work(&mut world.server, begun.remove(0)).unwrap();
    assert!(!world.server.is_working(1, &commit));
    assert_eq!(world.missing(content), [0u64; 0], "the client would send it again");
    assert!(world.begin(3, &create(3, "c", content)).is_empty(), "checked again without need");
    assert!(matches!(outcome(world.answer(1, &commit).unwrap()), Outcome::Done(_)));
    assert!(matches!(outcome(world.answer(2, &second).unwrap()), Outcome::Done(_)), "it is there already");
    work(&mut world.server, begun.remove(0)).unwrap();
    assert_eq!(world.server.disk.peek(content), Some(text.as_bytes()));
    assert!(!world.server.disk.is_at_risk(content));
    assert!(world.begin(1, &commit).is_empty(), "checked again without need");
    assert_eq!(world.missing(content), [0u64; 0]);
}

#[test]
fn nothing_is_added_while_parts_are_copied() {
    let mut world = World::new();
    let old = world.file(1, ROOT, "a", "aaaaabbbbb");
    let text = "aaaaaBBBBB";
    let content = Content::of(text.as_bytes());
    let hashes = vec![leaf(0, b"aaaaa"), leaf(1, b"BBBBB")];
    let compare = Request::Compare { content, node: old.id, first: 0, hashes };
    assert!(world.server.begin(false, 1, &compare).unwrap().is_empty(), "worked for somebody without access");
    let mut begun = world.begin(1, &compare);
    assert!(world.server.is_working(1, &compare));
    assert!(world.begin(1, &compare).is_empty());
    world.part(content, 5, b"BBBBB");
    assert_eq!(world.progress(content), (vec![0, 5], 0));
    work(&mut world.server, begun.remove(0)).unwrap();
    assert_eq!(world.progress(content), (vec![5], 2));
}

#[test]
fn results_for_forgotten_uploads_change_nothing() {
    let mut world = World::new();
    let content = world.upload("0123456789");
    let commit = create(1, "a", content);
    let late = world.begin(1, &commit).remove(0);
    world.server.restart().unwrap();
    world.server.finish(late.id, Ok(Done::Checked(false)));
    assert_eq!(world.missing(content), [0, 5]);
    world.part(content, 0, b"01234");
    world.server.finish(late.id, Err(Stopped));
    assert_eq!(world.missing(content), [5]);

    world.part(content, 5, b"56789");
    let current = world.begin(1, &commit).remove(0);
    for done in [Ok(Done::Checked(false)), Err(Stopped), Ok(Done::Copied(vec![0]))] {
        world.server.finish(late.id, done);
        assert!(world.server.is_working(1, &commit), "took the result of other work");
    }
    // What was checked is right, whoever asked for it.
    work(&mut world.server, late).unwrap();
    assert!(matches!(outcome(world.answer(1, &commit).unwrap()), Outcome::Done(_)));
    work(&mut world.server, current).unwrap();
}

#[test]
fn a_failure_while_checking_is_reported() {
    let mut world = World::new();
    let content = world.upload("0123456789");
    let commit = create(1, "a", content);
    let begun = world.begin(1, &commit).remove(0);
    world.server.finish(begun.id, Err(Stopped));
    assert!(!world.server.is_working(1, &commit));
    assert_eq!(world.answer(2, &create(2, "b", content)).map(outcome), Ok(Outcome::NeedContent));
    assert!(world.begin(1, &commit).is_empty());
    assert_eq!(world.answer(1, &commit), Err(Stopped), "nobody hears of the failure");
    world.server.restart().unwrap();
    assert_eq!(world.missing(content), [0, 5]);
}

#[test]
fn nobody_hears_of_a_change_before_it_is_durable() {
    let mut world = World::new();
    let [from, to, other] = [(1, "from"), (2, "to"), (3, "other")].map(|(n, name)| world.folder(n, ROOT, name));
    let file = world.file(4, from.id, "a", "text");
    let exchange = |world: &mut World, device: u32, request: Request| {
        let installation = device.to_le_bytes().repeat(4).try_into().unwrap();
        let requests = vec![request];
        let envelope = Envelope { installation, server: None, reached: None, next_change: 5_000, requests };
        let answer = world.server.exchange(SERVER, true, Origin { device, ..BY_ONE }, envelope).unwrap();
        let Reply::Ok { position, mut responses, .. } = answer.content else { panic!("stopped") };
        (responses.pop().unwrap(), position.seq, answer.after)
    };
    let feed = |since| Request::Feed { since };
    let before = world.server.durable();
    assert_eq!(before, world.server.state().seq);
    let (_, position, after) = exchange(&mut world, 2, feed(before));
    assert!(position == before && after > 0, "a new device isn't remembered yet");
    world.server.db_synced(world.server.commits());
    assert_eq!(exchange(&mut world, 2, feed(0)).2, 0);

    let change = |number, node: &Node, parent: NodeId| {
        let action = Action::Move { base: node.place_version, parent, name: node.name.clone() };
        Request::Commit { changes: vec![Change { id: ChangeId { device: 1, number }, node: node.id, action }] }
    };
    let moved = change(100, &file, to.id);
    let (_, position, after) = exchange(&mut world, 1, moved.clone());
    assert_eq!((position, world.server.durable()), (before + 1, before));
    assert!(after > 0 && !world.server.is_synced(after));
    assert!(exchange(&mut world, 1, moved).2 > 0, "a repeated change was confirmed too early");
    assert!(exchange(&mut world, 2, feed(before - 1)).2 > 0);
    for folder in [from.id, to.id, file.id] {
        assert!(exchange(&mut world, 2, Request::Folder { folder, after: String::new() }).2 > 0, "{folder:?}");
        assert!(exchange(&mut world, 2, Request::Name { folder, name: "a".into() }).2 > 0, "{folder:?}");
    }

    // Perhaps this was the same device under another number. It has to hear of
    // what it did before, also if it asks twice.
    for _ in 0..2 {
        let (answer, position, after) = exchange(&mut world, 3, feed(before));
        assert!(matches!(answer, Response::Feed { nodes, .. } if nodes.len() == 1));
        assert!(position == before + 1 && after > 0);
    }

    // Whatever is durable anyway can be told at once.
    let nothing = Response::Feed { since: before, upto: before, complete: true, nodes: Vec::new() };
    assert_eq!(exchange(&mut world, 2, feed(before)), (nothing, before, 0));
    let elsewhere = [
        Request::Folder { folder: other.id, after: String::new() },
        Request::Folder { folder: ROOT, after: String::new() },
        Request::Name { folder: ROOT, name: "other".into() },
        Request::Offer { content: file.content.unwrap() },
    ];
    for request in elsewhere {
        let (_, position, after) = exchange(&mut world, 2, request.clone());
        assert_eq!((position, after), (before, 0), "{request:?}");
    }

    // A sync only counts for what was stored before it began.
    let syncing = world.server.commits();
    let (_, position, later) = exchange(&mut world, 1, change(101, &other, to.id));
    assert_eq!(position, before + 2);
    world.server.db_synced(syncing);
    assert!(world.server.is_synced(after) && !world.server.is_synced(later));
    assert_eq!(world.server.durable(), before + 1);
    assert_eq!(exchange(&mut world, 2, Request::Folder { folder: from.id, after: String::new() }).2, 0);
    world.server.db_synced(world.server.commits());
    assert_eq!(world.server.durable(), before + 2);
    let (answer, position, after) = exchange(&mut world, 2, feed(before));
    assert!(matches!(answer, Response::Feed { nodes, .. } if nodes.len() == 2));
    assert_eq!((position, after), (before + 2, 0));
}
