//! Sends nonsense over a real connection. The server may refuse it, but must
//! neither fail itself nor stop serving others.

use holdall_core::protocol::*;
use holdall_simulator::Rng;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::Path;
use std::time::Duration;

fn send(to: SocketAddr, path: &str, token: &str, body: &[u8]) -> u16 {
    let mut stream = TcpStream::connect(to).unwrap();
    stream.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
    let head = format!(
        "POST {path} HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer {token}\r\n{PROTOCOL_HEADER}: {PROTOCOL}\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(head.as_bytes()).unwrap();
    stream.write_all(body).unwrap();
    let mut answer = Vec::new();
    stream.read_to_end(&mut answer).unwrap();
    std::str::from_utf8(&answer[9..12]).unwrap().parse().unwrap()
}

fn envelope(requests: Vec<Request>) -> Vec<u8> {
    let envelope = Envelope { installation: [1; 16], server: None, reached: None, next_change: u64::MAX, requests };
    postcard::to_stdvec(&envelope).unwrap()
}

fn requests(rng: &mut Rng) -> Vec<Request> {
    let numbers = [0, 1, 255, 1 << 18, 1 << 44, (1 << 44) + 1, 1 << 63, u64::MAX - ((1 << 18) - 1), u64::MAX];
    let mut number = || numbers[rng.below(numbers.len())];
    let content = Content { hash: [7; 32], size: number() };
    let own = Content::of(b"abc");
    let (node, attributes) = (NodeId { device: 1, number: number() as u32 }, Attributes::default());
    let change = |number, action| Change { id: ChangeId { device: 1, number }, node, action };
    let (base, seq) = (number(), number());
    let create = Action::Create { parent: ROOT, name: "a".into(), kind: Kind::File, content: Some(own), attributes };
    vec![
        Request::Feed { since: number() },
        Request::Offer { content },
        Request::Part { content, offset: number(), bytes: vec![1; 3] },
        Request::Part { content, offset: number(), bytes: vec![1; 1 << 18] },
        Request::Part { content: own, offset: 0, bytes: b"abc".into() },
        Request::Compare { content, node, first: number(), hashes: vec![[1; 32]; 3] },
        Request::Compare { content, node, first: 0, hashes: vec![[1; 32]; 1000] },
        Request::Commit {
            changes: vec![
                change(1, create),
                change(seq, Action::SetContent { base, content, attributes }),
                change(2, Action::Move { base, parent: node, name: "b".into() }),
            ],
        },
    ]
}

#[test]
fn nonsense_never_makes_the_server_fail() {
    let folder = Path::new(env!("CARGO_TARGET_TMPDIR")).join("hostile");
    let _ = std::fs::remove_dir_all(&folder);
    let token = holdall_server::devices::add(&folder, "hostile").unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    listener.set_nonblocking(true).unwrap();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let served = folder.clone();
    runtime.spawn(async move {
        let listener = tokio::net::TcpListener::from_std(listener).unwrap();
        holdall_server::serve(&served, listener).await.unwrap();
    });

    let mut rng = Rng::new(1);
    for round in 0..1_500 {
        let sent = requests(&mut rng);
        let mut body = envelope(sent.clone());
        let mut path = "/exchange";
        match rng.below(6) {
            0 => {}
            1 => body.truncate(rng.below(body.len())),
            2 => body = (0..rng.below(300)).map(|_| rng.next_u64() as u8).collect(),
            3 => {
                path = "/read";
                let node = NodeId { device: 1, number: 0 };
                let (size, part) = (rng.next_u64() >> rng.below(64), rng.next_u64() >> rng.below(64));
                let content = Content { hash: [7; 32], size };
                body = postcard::to_stdvec(&ReadRequest {
                    node,
                    content,
                    part,
                    from: rng.next_u64() as u32,
                    len: rng.next_u64() as u32,
                    known: vec![[7; 32]; rng.below(3)],
                })
                .unwrap();
            }
            _ => {
                for _ in 0..=rng.below(4) {
                    let at = rng.below(body.len().min(400));
                    body[at] = rng.next_u64() as u8;
                }
            }
        }
        let status = send(address, path, &token, &body);
        assert!(status < 500, "round {round}: {status} after {path} with {sent:?}");
    }

    // Small to ask, very large to answer.
    assert_eq!(send(address, "/exchange", &token, &envelope(vec![Request::Feed { since: 0 }; 100_000])), 400);
    assert_eq!(send(address, "/exchange", "1:wrong", &envelope(Vec::new())), 401);
    assert_eq!(send(address, "/exchange", &token, &envelope(vec![Request::Feed { since: 0 }])), 200);
    let wait = |known| postcard::to_stdvec(&WaitRequest { known }).unwrap();
    assert_eq!(send(address, "/wait", &token, &wait(u64::MAX)), 200);
    assert_eq!(send(address, "/wait", &token, &[0xff; 11]), 400);
    assert_eq!(send(address, "/wait", "1:wrong", &wait(0)), 401);
    let versions = postcard::to_stdvec(&VersionsRequest { node: ROOT }).unwrap();
    assert_eq!(send(address, "/versions", &token, &versions), 200);
    assert_eq!(send(address, "/versions", &token, &[0xff; 11]), 400);
    assert_eq!(send(address, "/versions", "1:wrong", &versions), 401);
    drop(runtime);
    std::fs::remove_dir_all(&folder).unwrap();
}
