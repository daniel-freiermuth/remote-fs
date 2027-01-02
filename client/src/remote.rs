use crate::line::Line;
use crate::network::Network;
use holdall_core::parts::part_len;
use holdall_core::protocol::{
    Content, Envelope, LONGEST_WAIT, NodeId, PROTOCOL, PROTOCOL_HEADER, Part, ReadRequest, Reply, Seq, VersionsRequest,
    WaitRequest,
};
use reqwest::redirect::Policy;
use reqwest::{Client, RequestBuilder, StatusCode, Url};
use serde::Serialize;
use serde::de::DeserializeOwned;
use std::error::Error;
use std::io::{self, Read};
use std::net::IpAddr;
use std::sync::{Condvar, Mutex, PoisonError};
use std::time::{Duration, Instant};
use tokio::runtime::{self, Runtime};
use tokio::sync::watch;

/// Uncompressed. Real ones have a few MB.
const MAX_REPLY: u64 = 256 * 1024 * 1024;

/// Without any progress. The complete request may take longer.
const TIMEOUT: Duration = Duration::from_secs(60);
/// A connection can break without a sign, e.g. after changing networks. It is
/// given up when nothing we send arrives for `NO_ANSWER`. An unused one is
/// tested after `SILENCE`.
const SILENCE: Duration = Duration::from_secs(10);
const TEST_AGAIN: Duration = Duration::from_secs(3);
const NO_ANSWER: Duration = Duration::from_secs(6);
/// Reading goes on if the connection comes back within this time, e.g. in a
/// tunnel or while the server restarts. Afterwards it fails at once, or every
/// file of a folder would take that long.
const PATIENCE: Duration = Duration::from_secs(30);
/// After losing the connection or finding a new network. Then more and more.
pub(crate) const FIRST_REST: Duration = Duration::from_millis(100);
const LONGEST_REST: Duration = Duration::from_secs(1);
/// Something else arrives at the same time.
pub(crate) const BUSY: &str = "the connection is very slow";

/// Whoever reads the token on its way can use it. So it's only sent encrypted,
/// or to this machine.
fn is_private(url: &Url) -> bool {
    let host = url.host_str().unwrap_or_default().trim_matches(['[', ']']);
    let this_machine = host == "localhost" || host.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback());
    url.scheme() == "https" || (url.scheme() == "http" && this_machine)
}

fn explain(error: &reqwest::Error) -> String {
    let mut cause: Option<&dyn Error> = Some(error);
    while let Some(e) = cause {
        if let Some(e) = e.downcast_ref::<rustls::Error>() {
            return format!("no secure connection to the server: {e}");
        }
        // An `io::Error` doesn't name what it contains as its source.
        let inner = e.downcast_ref::<io::Error>().and_then(io::Error::get_ref);
        cause = inner.map(|e| e as &dyn Error).or_else(|| e.source());
    }
    if error.is_connect() { "offline".into() } else { error.to_string() }
}

#[derive(Debug)]
struct Failure {
    text: String,
    /// Whether the server wasn't reached, which may change at any time.
    temporary: bool,
}

impl From<&str> for Failure {
    fn from(text: &str) -> Self {
        Self { text: text.into(), temporary: false }
    }
}

/// How long to wait before trying again.
pub(crate) struct Retry {
    network: watch::Receiver<()>,
    pause: Duration,
    first: Duration,
    longest: Duration,
}

/// The server, as reached over HTTP.
pub struct Remote {
    url: String,
    token: String,
    device: u32,
    /// Counts how often the connections were replaced.
    http: Mutex<(u64, Client)>,
    /// Only for the connections. Everything else runs in normal threads.
    runtime: Runtime,
    network: Network,
    /// Files being read.
    pub(crate) line: Line,
    /// Files being sent.
    pub(crate) uploads: Line,
    /// Parts of files on their way, in both directions.
    transfers: Mutex<usize>,
    /// The first of them has begun.
    busy: Condvar,
    /// Tells about every new network. Whoever waits for an answer gives up.
    networks: watch::Sender<()>,
    /// Without a connection: how long reading waits for one.
    patient_until: Mutex<Option<Instant>>,
    /// When something has arrived from the server.
    heard: Mutex<Option<Instant>>,
}

/// `Client` keeps unused connections and uses them again.
fn new_client(encrypted: bool) -> io::Result<Client> {
    let mut http = Client::builder();
    if !encrypted {
        // Otherwise it fails on machines without any certificates.
        http = http.tls_certs_only([]);
    }
    http.redirect(Policy::none())
        .connect_timeout(Duration::from_secs(10))
        .tcp_keepalive(SILENCE)
        .tcp_keepalive_interval(TEST_AGAIN)
        .tcp_keepalive_retries(2)
        .tcp_user_timeout(NO_ANSWER)
        .build()
        .map_err(io::Error::other)
}

impl Remote {
    pub fn new(url: &str, token: &str) -> io::Result<Self> {
        let device = token.split_once(':').and_then(|(number, _)| number.parse().ok());
        let address = Url::parse(url).map_err(io::Error::other)?;
        if !is_private(&address) {
            return Err(io::Error::other("the server's address must start with https://"));
        }
        Ok(Self {
            url: url.trim_end_matches('/').to_owned(),
            token: token.to_owned(),
            device: device.ok_or_else(|| io::Error::other("this is not a device token"))?,
            http: Mutex::new((0, new_client(address.scheme() == "https")?)),
            runtime: runtime::Builder::new_multi_thread().worker_threads(1).enable_all().build()?,
            network: Network::new(),
            line: Line::for_reads(),
            uploads: Line::for_uploads(),
            transfers: Mutex::new(0),
            busy: Condvar::new(),
            networks: watch::Sender::new(()),
            // Nobody knows yet whether there is a connection at all.
            patient_until: Mutex::new(Some(Instant::now())),
            heard: Mutex::new(None),
        })
    }

    /// Replaces all connections as soon as this machine changes to another
    /// network. They would be tried for seconds otherwise.
    pub(crate) fn watch_network(&self) -> io::Error {
        self.network.watch(|| {
            self.forget_connections(self.client().0);
            self.line.measure_again();
            self.uploads.measure_again();
            self.networks.send_replace(());
        })
    }

    pub(crate) fn retry(&self, first: Duration, longest: Duration) -> Retry {
        Retry { network: self.networks.subscribe(), pause: first, first, longest }
    }

    /// Returns at once if the network has changed since the last attempt.
    pub(crate) fn rest(&self, retry: &mut Retry) {
        let changed = async { tokio::time::timeout(retry.pause, retry.network.changed()).await.is_ok() };
        let changed = self.runtime.block_on(changed);
        retry.pause = if changed { retry.first } else { (retry.pause * 2).min(retry.longest) };
    }

    /// Remembers since when there is no connection.
    fn note(&self, reached: bool) {
        let mut until = self.patient_until.lock().unwrap_or_else(PoisonError::into_inner);
        if reached {
            *until = None;
        } else {
            until.get_or_insert_with(|| Instant::now() + PATIENCE);
        }
    }

    fn is_patient(&self) -> bool {
        self.patient_until.lock().unwrap_or_else(PoisonError::into_inner).is_none_or(|until| Instant::now() < until)
    }

    /// Whether the connection works, though maybe not for everything at once.
    fn hears(&self) -> bool {
        let heard = *self.heard.lock().unwrap_or_else(PoisonError::into_inner);
        heard.is_some_and(|at| at.elapsed() < NO_ANSWER)
    }

    fn client(&self) -> (u64, Client) {
        self.http.lock().unwrap_or_else(PoisonError::into_inner).clone()
    }

    /// If one connection breaks, the others probably have too, e.g. after
    /// changing networks. Trying them one by one would take too long.
    fn forget_connections(&self, used: u64) {
        let Ok(new) = new_client(self.url.starts_with("https:")) else { return };
        let mut http = self.http.lock().unwrap_or_else(PoisonError::into_inner);
        if http.0 == used {
            let old = std::mem::replace(&mut *http, (used + 1, new));
            drop(http);
            drop(old);
        }
    }

    pub fn device(&self) -> u32 {
        self.device
    }

    fn post(&self, path: &str, body: Vec<u8>, timeout: Duration) -> Result<Vec<u8>, Failure> {
        // In this order: what changes in between is noticed.
        let mut network = self.networks.subscribe();
        let (used, http) = self.client();
        let request = http.post(format!("{}/{path}", self.url)).bearer_auth(&self.token);
        // Nobody tells how much of it has arrived, so it may take as long as with
        // 1000 bytes per second.
        let sending = Duration::from_millis(body.len() as u64);
        let request = request.header(PROTOCOL_HEADER, PROTOCOL).body(body);
        let answer = self.runtime.block_on(async {
            tokio::select! {
                answer = self.answer(request, used, sending, timeout) => answer,
                _ = network.changed() => Err(Failure { text: "the network has changed".into(), temporary: true }),
            }
        });
        self.note(!answer.as_ref().is_err_and(|e| e.temporary));
        answer
    }

    async fn answer(
        &self,
        request: RequestBuilder,
        used: u64,
        sending: Duration,
        timeout: Duration,
    ) -> Result<Vec<u8>, Failure> {
        let failed = |e: reqwest::Error| {
            if !e.is_connect() {
                self.forget_connections(used);
            }
            Failure { text: if self.hears() { BUSY.into() } else { explain(&e) }, temporary: true }
        };
        let too_long = |_| {
            self.forget_connections(used);
            Failure { text: if self.hears() { BUSY } else { "the server doesn't answer" }.into(), temporary: true }
        };
        let response = tokio::time::timeout(sending + timeout, request.send()).await;
        let mut response = response.map_err(too_long)?.map_err(failed)?;
        if let Some(server) = response.remote_addr() {
            self.network.reached(server);
        }
        let version = response.headers().get(PROTOCOL_HEADER).and_then(|v| v.to_str().ok()?.parse::<u32>().ok());
        match version {
            Some(PROTOCOL) => {}
            Some(newer) if newer > PROTOCOL => return Err("the server is newer; please update this client".into()),
            Some(_) => return Err("the server is older than this client; please update the server".into()),
            None if matches!(response.status().as_u16(), 502..=504) => {
                return Err(Failure { text: "the reverse proxy doesn't reach the server".into(), temporary: true });
            }
            None => return Err("this address doesn't answer like a file server".into()),
        }
        match response.status() {
            StatusCode::OK => {
                let mut answer = Vec::new();
                loop {
                    // The others may have trouble only because this one is busy.
                    self.note(true);
                    *self.heard.lock().unwrap_or_else(PoisonError::into_inner) = Some(Instant::now());
                    let next = tokio::time::timeout(timeout, response.chunk()).await;
                    let Some(bytes) = next.map_err(too_long)?.map_err(failed)? else { return Ok(answer) };
                    answer.extend_from_slice(&bytes);
                }
            }
            StatusCode::UNAUTHORIZED => Err("the server doesn't accept this device".into()),
            status => Err(format!("the server answered {status}").as_str().into()),
        }
    }

    pub fn exchange(&self, envelope: &Envelope) -> Result<Reply, String> {
        let body = postcard::to_stdvec(envelope).map_err(|e| e.to_string())?;
        let answer = self.post("exchange", body, TIMEOUT).map_err(|e| e.text)?;
        let mut bytes = Vec::new();
        let reader = zstd::Decoder::with_buffer(&answer[..]).map_err(|e| e.to_string())?;
        reader.take(MAX_REPLY).read_to_end(&mut bytes).map_err(|e| e.to_string())?;
        postcard::from_bytes(&bytes).map_err(|e| e.to_string())
    }

    /// Waits for a connection if it was lost just now, and for others unless a
    /// program waits for this part. The part still has to be checked.
    pub(crate) fn read(&self, mut request: ReadRequest, is_awaited: impl Fn() -> bool) -> Result<Part, String> {
        let _place = self.line.enter(is_awaited);
        let _transfer = self.transfer();
        let len = part_len(request.content.size, request.part) as usize;
        let (mut proof, mut all) = (Vec::new(), Vec::new());
        loop {
            request.from = all.len() as u32;
            request.len = self.line.piece() as u32;
            // The beginning never waits: it may be all of a small file.
            let turn = if all.is_empty() { None } else { self.line.take_turns() };
            let start = Instant::now();
            let piece: Part = self.ask("read", &request)?;
            self.line.succeeded(start.elapsed());
            drop(turn);
            if all.is_empty() {
                proof = piece.proof;
            }
            let Some(bytes) = piece.bytes else { return Ok(Part { proof, bytes: None }) };
            all.extend_from_slice(&bytes);
            if all.len() >= len || bytes.is_empty() {
                return Ok(Part { proof, bytes: Some(all) });
            }
            // It isn't any of them, or the server would have said so.
            request.known.clear();
        }
    }

    /// What this file contained so far. Not checked in any way.
    pub(crate) fn versions(&self, node: NodeId) -> Result<Vec<Content>, String> {
        self.ask("versions", &VersionsRequest { node })
    }

    /// Waits for a connection if it was lost just now.
    fn ask<T: DeserializeOwned>(&self, path: &str, request: &impl Serialize) -> Result<T, String> {
        let body = postcard::to_stdvec(request).map_err(|e| e.to_string())?;
        let mut retry = self.retry(FIRST_REST, LONGEST_REST);
        let answer = loop {
            match self.post(path, body.clone(), TIMEOUT) {
                Err(e) if e.temporary && self.is_patient() => self.rest(&mut retry),
                answer => break answer.map_err(|e| e.text)?,
            }
        };
        postcard::from_bytes(&answer).map_err(|e| e.to_string())
    }

    /// How many parts the connection takes at once.
    pub(crate) fn reads(&self) -> usize {
        self.line.size()
    }

    /// A program has begun to wait for a part that is already asked for.
    pub(crate) fn hurry(&self) {
        self.line.hurry();
    }

    /// Must be kept while parts of files are sent or received.
    pub(crate) fn transfer(&self) -> Transfer<'_> {
        *self.transfers.lock().unwrap_or_else(PoisonError::into_inner) += 1;
        self.busy.notify_one();
        Transfer(self)
    }

    /// Waits for the next transfer, and then finds out how long the queue in front of
    /// the connection is. The transfers themselves don't tell: nobody knows how
    /// much of a part has arrived, and a single lost packet delays it as well.
    pub(crate) fn measure_queue(&self) {
        let transfers = self.transfers.lock().unwrap_or_else(PoisonError::into_inner);
        drop(self.busy.wait_while(transfers, |count| *count == 0).unwrap_or_else(PoisonError::into_inner));
        let sent = Instant::now();
        // The server answers at once, because it has another number.
        if self.wait(Seq::MAX).is_ok() {
            self.line.measured(sent, sent.elapsed());
            self.uploads.measured(sent, sent.elapsed());
        }
    }

    /// Returns the number of the last change, usually once it isn't `known`.
    pub fn wait(&self, known: Seq) -> Result<Seq, String> {
        let body = postcard::to_stdvec(&WaitRequest { known }).map_err(|e| e.to_string())?;
        let answer = self.post("wait", body, LONGEST_WAIT + NO_ANSWER).map_err(|e| e.text)?;
        postcard::from_bytes(&answer).map_err(|e| e.to_string())
    }
}

pub(crate) struct Transfer<'a>(&'a Remote);

impl Drop for Transfer<'_> {
    fn drop(&mut self) {
        *self.0.transfers.lock().unwrap_or_else(PoisonError::into_inner) -= 1;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use std::net::TcpListener;
    use std::thread;

    #[test]
    fn attempts_get_rarer_until_the_network_changes() {
        let [first, longest] = [20, 70].map(Duration::from_millis);
        let remote = Remote::new("http://127.0.0.1:7070", "1:abc").unwrap();
        let mut retry = remote.retry(first, longest);
        let start = Instant::now();
        let pauses = [(); 4].map(|()| {
            remote.rest(&mut retry);
            retry.pause.as_millis()
        });
        assert_eq!(pauses, [40, 70, 70, 70]);
        assert!(start.elapsed() >= Duration::from_millis(20 + 40 + 70 + 70), "the server is asked without a break");

        // Also if it has changed during the last attempt.
        retry.pause = Duration::from_secs(60);
        remote.networks.send_replace(());
        remote.rest(&mut retry);
        assert_eq!(retry.pause, first);
        assert!(start.elapsed() < Duration::from_secs(30), "a new network isn't used at once");
    }

    /// Answers one request with these pieces, each after a pause.
    fn server(pause: u64, pieces: &'static [&'static str]) -> Remote {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let remote = Remote::new(&format!("http://{}", listener.local_addr().unwrap()), "1:abc").unwrap();
        thread::spawn(move || {
            let mut client = listener.accept().unwrap().0;
            let mut request = Vec::new();
            while !request.ends_with(b"end") {
                let mut some = [0; 1000];
                let n = client.read(&mut some).unwrap();
                request.extend_from_slice(&some[..n]);
            }
            let length: usize = pieces.iter().map(|p| p.len()).sum();
            let head = format!("HTTP/1.1 200 OK\r\n{PROTOCOL_HEADER}: {PROTOCOL}\r\ncontent-length: {length}\r\n\r\n");
            for piece in [head.as_str()].iter().chain(pieces) {
                thread::sleep(Duration::from_millis(pause));
                let _ = client.write_all(piece.as_bytes());
            }
            thread::sleep(Duration::from_secs(5));
        });
        remote
    }

    /// What was on its way in one direction delays the other one, too.
    #[test]
    fn the_queue_is_measured_during_every_transfer() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let remote = Remote::new(&format!("http://{}", listener.local_addr().unwrap()), "1:abc").unwrap();
        thread::spawn(move || {
            for client in listener.incoming() {
                let mut client = client.unwrap();
                let _ = client.read(&mut [0; 4096]);
                let head = format!("HTTP/1.1 200 OK\r\n{PROTOCOL_HEADER}: {PROTOCOL}\r\nconnection: close\r\n");
                let _ = client.write_all(format!("{head}content-length: 1\r\n\r\n\u{1}").as_bytes());
            }
        });
        thread::scope(|scope| {
            let measuring = scope.spawn(|| remote.measure_queue());
            thread::sleep(Duration::from_millis(200));
            assert!(!measuring.is_finished(), "nothing is sent, so this wastes the battery");
            let transfer = remote.transfer();
            measuring.join().unwrap();
            drop(transfer);
            let measuring = scope.spawn(|| remote.measure_queue());
            thread::sleep(Duration::from_millis(200));
            assert!(!measuring.is_finished(), "the transfer has ended");
            drop(remote.transfer());
            let _transfer = remote.transfer();
            measuring.join().unwrap();
        });
        for line in [&remote.line, &remote.uploads] {
            let before = line.size();
            let _places: Vec<_> = (0..before).map(|_| line.enter(|| false)).collect();
            let piece = line.piece();
            line.succeeded(Duration::ZERO);
            assert!(line.piece() > piece, "it may have more now");
        }
    }

    #[test]
    fn a_part_is_asked_for_until_it_is_complete() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let remote = Remote::new(&format!("http://{}", listener.local_addr().unwrap()), "1:abc").unwrap();
        // The last one shouldn't be asked for. The second time, the server has nothing.
        let (answers, asked) = ([&[1; 3][..], &[2; 2], &[3; 9], &[]], std::sync::atomic::AtomicUsize::new(0));
        thread::scope(|scope| {
            scope.spawn(|| {
                for bytes in answers {
                    let (mut client, _) = listener.accept().unwrap();
                    let _ = client.read(&mut [0; 4096]);
                    asked.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    let part = Part { proof: vec![[bytes.len() as u8; 32]], bytes: Some(bytes.into()) };
                    let body = postcard::to_stdvec(&part).unwrap();
                    let head = format!("HTTP/1.1 200 OK\r\n{PROTOCOL_HEADER}: {PROTOCOL}\r\nconnection: close\r\n");
                    let _ = client.write_all(format!("{head}content-length: {}\r\n\r\n", body.len()).as_bytes());
                    let _ = client.write_all(&body);
                }
            });
            let read = |size| {
                let (node, content) = (holdall_core::protocol::ROOT, Content { hash: [0; 32], size });
                let request = ReadRequest { node, content, part: 0, from: 0, len: 0, known: Vec::new() };
                remote.read(request, || true).unwrap()
            };
            let part = read(5);
            assert_eq!((part.bytes.unwrap(), part.proof), (vec![1, 1, 1, 2, 2], vec![[3; 32]]));
            assert_eq!(asked.load(std::sync::atomic::Ordering::Relaxed), 2);
            assert_eq!(read(20).bytes.unwrap(), [3; 9], "asks for ever");
            assert_eq!(asked.load(std::sync::atomic::Ordering::Relaxed), 4);
        });
    }

    const LIMIT: Duration = Duration::from_millis(600);

    #[test]
    fn slow_answers_arrive_as_long_as_there_is_progress() {
        let remote = server(250, &["a", "b", "c", "d"]);
        let answer = remote.post("read", b"end".into(), LIMIT);
        assert!(answer.is_ok_and(|a| a == b"abcd"));
        assert!(remote.hears());
    }

    #[test]
    fn silence_is_given_up() {
        for pieces in [&["a", "b"][..], &[]] {
            let answer = server(1500, pieces).post("read", b"end".into(), LIMIT);
            let failure = answer.expect_err("the server is silent for too long");
            assert_eq!(failure.text, "the server doesn't answer");
            assert!(failure.temporary);
        }
        // The head arrives in time, the rest doesn't.
        let remote = server(500, &["a"]);
        *remote.heard.lock().unwrap() = Some(Instant::now());
        let failure = remote.post("read", b"end".into(), Duration::from_millis(100)).expect_err("silent");
        assert_eq!(failure.text, BUSY);
    }

    #[test]
    fn long_requests_may_take_longer() {
        let mut body = vec![0; 3000];
        body.extend(b"end");
        assert!(server(1500, &[]).post("exchange", body, LIMIT).is_ok());
    }
}
