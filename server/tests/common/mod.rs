//! A server in this process, and requests as clients send them.

use holdall_core::parts::PART;
use holdall_core::protocol::*;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

pub(crate) struct Server {
    address: SocketAddr,
    tokens: [String; 2],
}

impl Server {
    /// In a new folder.
    pub(crate) fn start(folder: PathBuf) -> Self {
        let tokens = ["a", "b"].map(|name| holdall_server::devices::add(&folder, name).unwrap());
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let listener = runtime.block_on(tokio::net::TcpListener::bind("127.0.0.1:0")).unwrap();
        let address = listener.local_addr().unwrap();
        thread::spawn(move || runtime.block_on(holdall_server::serve(&folder, listener)));
        let server = Self { address, tokens };
        // The first exchange of a device waits for the disk.
        for device in [1, 2] {
            server.exchange(device, Vec::new());
        }
        server
    }

    fn post(&self, path: &str, device: usize, body: &[u8]) -> Vec<u8> {
        let mut stream = TcpStream::connect(self.address).unwrap();
        let head = format!(
            "POST /{path} HTTP/1.1\r\nhost: a\r\nconnection: close\r\nauthorization: Bearer {}\r\n\
             {PROTOCOL_HEADER}: {PROTOCOL}\r\ncontent-length: {}\r\n\r\n",
            self.tokens[device - 1],
            body.len()
        );
        stream.write_all(head.as_bytes()).unwrap();
        stream.write_all(body).unwrap();
        let mut answer = Vec::new();
        stream.read_to_end(&mut answer).unwrap();
        assert!(answer.starts_with(b"HTTP/1.1 200"), "{}", String::from_utf8_lossy(&answer));
        let start = answer.windows(4).position(|w| w == b"\r\n\r\n").unwrap() + 4;
        answer.split_off(start)
    }

    /// Opens a file: reads its first part.
    pub(crate) fn read(&self, device: usize, node: NodeId, content: Content) -> Vec<u8> {
        let request = ReadRequest { node, content, part: 0, from: 0, len: u32::MAX, known: Vec::new() };
        self.post("read", device, &postcard::to_stdvec(&request).unwrap())
    }

    /// As device 1 or 2.
    pub(crate) fn exchange(&self, device: usize, requests: Vec<Request>) -> Vec<Response> {
        let envelope = Envelope {
            installation: [device as u8; 16],
            server: None,
            reached: None,
            next_change: 1_000_000,
            requests,
        };
        let answer = self.post("exchange", device, &postcard::to_stdvec(&envelope).unwrap());
        let reply = zstd::decode_all(answer.as_slice()).unwrap();
        match postcard::from_bytes(&reply).unwrap() {
            Reply::Ok { responses, .. } => responses,
            Reply::Halt(halt) => panic!("stopped: {halt:?}"),
        }
    }

    /// Sends new bytes and returns the content, without using it for a file.
    pub(crate) fn upload(&self, device: usize, bytes: impl Fn(u64) -> Vec<u8>, parts: u64) -> Content {
        let mut hasher = blake3::Hasher::new();
        (0..parts).for_each(|n| {
            hasher.update(&bytes(n));
        });
        let content = Content { hash: *hasher.finalize().as_bytes(), size: hasher.count() };
        for first in (0..parts).step_by(32) {
            let part = |n| Request::Part { content, offset: n * PART, bytes: bytes(n) };
            self.exchange(device, (first..parts.min(first + 32)).map(part).collect());
        }
        content
    }

    /// Until the server has checked the content.
    pub(crate) fn create(&self, device: usize, number: u64, content: Content) -> Node {
        let id = ChangeId { device: device as u32, number };
        let node = NodeId { device: device as u32, number: number as u32 };
        let name = format!("{device} {number}");
        let attributes = Attributes::default();
        let action = Action::Create { parent: ROOT, name, kind: Kind::File, content: Some(content), attributes };
        loop {
            let changes = vec![Change { id, node, action: action.clone() }];
            match self.exchange(device, vec![Request::Commit { changes }]).as_slice() {
                [Response::Results(results)] => match results.as_slice() {
                    [(_, Outcome::Done(node))] => return node.clone(),
                    [(_, Outcome::NeedContent)] => {}
                    other => panic!("unexpected {other:?}"),
                },
                other => panic!("unexpected {other:?}"),
            }
        }
    }
}

/// No part is like another.
pub(crate) fn noise(n: u64) -> Vec<u8> {
    let mut bytes = vec![0; PART as usize];
    blake3::Hasher::new().update(&n.to_le_bytes()).finalize_xof().fill(&mut bytes);
    bytes
}

/// What others wait for while `work` is done: how long that took, and each
/// answer. With a pause between them, slow answers count as often as fast ones.
pub(crate) fn meanwhile(
    server: &Server,
    pause: Duration,
    others: impl Fn(u64) + Sync,
    work: impl FnOnce(&Server),
) -> (Duration, Vec<Duration>) {
    /// Also if something fails, or the others would go on forever.
    struct Ends<'a>(&'a AtomicBool);
    impl Drop for Ends<'_> {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Relaxed);
        }
    }

    let done = AtomicBool::new(false);
    thread::scope(|s| {
        let waited = s.spawn(|| {
            let mut waited = Vec::new();
            for n in 1.. {
                if done.load(Ordering::Relaxed) {
                    break;
                }
                let start = Instant::now();
                others(n);
                waited.push(start.elapsed());
                thread::sleep(pause);
            }
            waited
        });
        let ends = Ends(&done);
        let start = Instant::now();
        work(server);
        let took = start.elapsed();
        drop(ends);
        (took, waited.join().unwrap())
    })
}

/// The typical time, what one in twenty exceeds, and the longest.
pub(crate) fn typical(mut waited: Vec<Duration>) -> String {
    waited.sort();
    let at = |percent: usize| waited[(waited.len() - 1) * percent / 100];
    format!("{:.1?}, 5% above {:.1?}, at most {:.1?} ({} times)", at(50), at(95), at(100), waited.len())
}
