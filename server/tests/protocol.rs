//! Notices changes to the messages between client and server.

use holdall_core::protocol::*;

const NODE: NodeId = NodeId { device: 300, number: 7 };
const CONTENT: Content = Content { hash: [5; 32], size: 1_000 };
const ATTRIBUTES: Attributes = Attributes { modified: 1_000_000, executable: true };

fn node() -> Node {
    Node {
        id: NODE,
        parent: ROOT,
        name: "näme".into(),
        kind: Kind::File,
        content: Some(CONTENT),
        attributes: ATTRIBUTES,
        deleted: false,
        content_version: 1_001,
        place_version: 1_002,
        seq: 1_003,
    }
}

fn requests() -> Vec<Request> {
    let (parent, name, base) = (ROOT, "name".to_owned(), 77);
    let actions = vec![
        Action::Create {
            parent,
            name: name.clone(),
            kind: Kind::Folder,
            content: Some(CONTENT),
            attributes: ATTRIBUTES,
        },
        Action::SetContent { base, content: CONTENT, attributes: ATTRIBUTES },
        Action::SetAttributes { base, attributes: ATTRIBUTES },
        Action::Move { base, parent, name },
        Action::Delete { base },
    ];
    let change = |action| Change { id: ChangeId { device: 300, number: 9 }, node: NODE, action };
    vec![
        Request::Feed { since: 3 },
        Request::Folder { folder: NODE, after: "a".into() },
        Request::Name { folder: NODE, name: "a".into() },
        Request::Offer { content: CONTENT },
        Request::Part { content: CONTENT, offset: 4, bytes: vec![1, 2, 3] },
        Request::Commit { changes: actions.into_iter().map(change).collect() },
        Request::Compare { content: CONTENT, node: NODE, first: 5, hashes: vec![[7; 32]] },
    ]
}

fn responses() -> Vec<Response> {
    let outcomes = [
        Outcome::Done(node()),
        Outcome::Merged(node()),
        Outcome::Conflict { original: node(), copy: node() },
        Outcome::Refused(Refusal::NoAccess),
        Outcome::Refused(Refusal::UnknownNode),
        Outcome::Refused(Refusal::InvalidName),
        Outcome::Refused(Refusal::Unreadable),
        Outcome::NeedContent,
    ];
    let result = |outcome| (ChangeId { device: 300, number: 9 }, outcome);
    vec![
        Response::Feed { since: 1, upto: 2, complete: true, nodes: vec![node()] },
        Response::Folder { folder: NODE, after: "a".into(), complete: false, nodes: vec![node()] },
        Response::Name { folder: NODE, name: "a".into(), nodes: vec![node()] },
        Response::Missing { content: CONTENT, offsets: vec![0, 500], compared: 2 },
        Response::Denied { content: CONTENT },
        Response::Results(outcomes.map(result).into()),
    ]
}

#[test]
fn every_change_to_the_messages_has_a_new_version() {
    let position = Position { run: 4, run_id: [6; 16], seq: 5 };
    let (server, reached) = (Some([2; 16]), Some(position));
    let envelope = Envelope { installation: [1; 16], server, reached, next_change: 6, requests: requests() };
    let older = Halt::ServerIsOlder(vec![position]);
    let halts = [Halt::OtherInstallation, Halt::OtherServer, older, Halt::ClientIsOlder];
    let mut messages = vec![
        postcard::to_stdvec(&envelope),
        postcard::to_stdvec(&Reply::Ok { server: [3; 16], position, responses: responses() }),
        postcard::to_stdvec(&ReadRequest {
            node: NODE,
            content: CONTENT,
            part: 2,
            from: 3,
            len: 4,
            known: vec![[5; 32]],
        }),
        postcard::to_stdvec(&Part { proof: vec![[4; 32]], bytes: Some(vec![1, 2, 3]) }),
        postcard::to_stdvec(&VersionsRequest { node: NODE }),
        postcard::to_stdvec(&vec![CONTENT]),
        postcard::to_stdvec(&WaitRequest { known: 8 }),
    ];
    messages.extend(halts.map(|halt| postcard::to_stdvec(&Reply::Halt(halt))));
    let all: Vec<u8> = messages.into_iter().flat_map(Result::unwrap).collect();
    let now = (PROTOCOL, blake3::hash(&all).to_hex().to_string());
    assert_eq!(
        (now.0, now.1.as_str()),
        (9, "8c3b14b84a2d0d135ca00aa4e6194b6823b8522c6a0e5a3f914708d97006239a"),
        "the messages have changed: increase PROTOCOL, then put both values here"
    );
}
