//! Minimal server: exchanges changes with clients and hands out content.
//!
//! There is no encryption yet, so it must only listen on this machine or
//! inside a VPN.

// Must be flawless, see "Quality" in design.md. Nothing may crash by accident;
// where something can't happen, `expect` says why.
#![cfg_attr(
    not(test),
    warn(
        clippy::unwrap_used,
        clippy::indexing_slicing,
        clippy::string_slice,
        clippy::panic,
        clippy::unreachable,
        clippy::wildcard_enum_match_arm,
        clippy::let_underscore_must_use
    )
)]

pub mod devices;
mod disk;
mod trees;

use axum::Router;
use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, Request, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::middleware::{Next, from_fn};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use disk::{Disk, Files, Job};
use holdall_core::disk::Result as Stored;
use holdall_core::parts;
use holdall_core::protocol::{
    self as protocol, Envelope, Id, LONGEST_WAIT, MAX_VERSIONS, PROTOCOL, PROTOCOL_HEADER, ReadRequest, Seq,
    VersionsRequest, WaitRequest,
};
use holdall_core::server::{Limits, Origin, Server, Work};
use holdall_storage::Reader;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::watch;
use tokio::time::timeout;

/// Higher levels take longer and save almost nothing here.
const COMPRESSION: i32 = 3;
/// Answers with lists are large. Clients need at most three at once.
const MAX_LISTS: usize = 8;
const MAX_REQUEST: usize = 32 * 1024 * 1024;
/// How long an exchange waits until large content is checked. Then the client
/// hears that this isn't finished, and other changes of this device can go on.
const PATIENCE: Duration = Duration::from_millis(500);
/// Bytes that are checked together, unless a single file is larger.
const GROUP: u64 = 64_000_000;

struct App {
    folder: PathBuf,
    id: Id,
    core: Mutex<Server<Disk>>,
    files: Arc<Files>,
    /// To open files without the lock: a slow disk can hold up whoever has it.
    reader: Arc<Reader>,
    /// Some work is finished.
    finished: Condvar,
    /// How long an exchange waits for that, see `PATIENCE`.
    patience: Duration,
    /// Held while the database is synced. Whoever waited here usually finds that
    /// its change was taken along.
    syncing: Mutex<()>,
    /// The number of the last durable change. Whoever waits for it needs neither the
    /// lock nor the database.
    last_change: watch::Sender<Seq>,
}

type Answer<T> = Result<T, StatusCode>;

fn broken(e: io::Error) -> StatusCode {
    eprintln!("request failed: {e}");
    StatusCode::INTERNAL_SERVER_ERROR
}

fn is_list(request: &protocol::Request) -> bool {
    use protocol::Request::{Feed, Folder, Name};
    matches!(request, Feed { .. } | Folder { .. } | Name { .. })
}

/// In nanoseconds since 1970.
fn now() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_nanos() as i64)
}

/// Small ones come first and together, so they don't wait for large ones.
fn groups<T>(mut all: Vec<T>, size: impl Fn(&T) -> u64) -> Vec<Vec<T>> {
    all.sort_by_key(&size);
    let mut groups: Vec<Vec<T>> = Vec::new();
    let mut bytes = 0;
    for one in all {
        bytes += size(&one);
        match groups.last_mut() {
            Some(group) if bytes <= GROUP => group.push(one),
            _ => {
                bytes = size(&one);
                groups.push(vec![one]);
            }
        }
    }
    groups
}

impl App {
    fn new(folder: &Path, id: Id, mut server: Server<Disk>) -> io::Result<Self> {
        let last_change = watch::Sender::new(server.durable());
        let files = server.disk.files.clone();
        let reader = server.disk.reader()?;
        let (core, finished) = (Mutex::new(server), Condvar::new());
        Ok(Self {
            folder: folder.to_owned(),
            id,
            core,
            files,
            reader,
            finished,
            patience: PATIENCE,
            syncing: Mutex::new(()),
            last_change,
        })
    }

    /// A crashed request must not take the others down. It may have left the
    /// memory half changed, but never the disk, so everything is read again.
    fn core(&self) -> MutexGuard<'_, Server<Disk>> {
        self.core.lock().unwrap_or_else(|poisoned| {
            eprintln!("a request has crashed; starting again from the disk");
            let mut server = poisoned.into_inner();
            if server.restart().is_err() {
                std::process::exit(1);
            }
            self.core.clear_poison();
            server
        })
    }

    /// Memory and disk may differ after a failure; only the disk counts.
    fn with_core<T>(&self, work: impl FnOnce(&mut Server<Disk>) -> Stored<T>) -> Answer<T> {
        let mut server = self.core();
        let result = work(&mut server);
        if result.is_err() && server.restart().is_err() {
            // Untested: ends the process.
            std::process::exit(1);
        }
        let seq = server.durable();
        self.last_change.send_if_modified(|last| std::mem::replace(last, seq) != seq);
        result.map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)
    }

    /// Takes long, so nobody waits for the lock meanwhile.
    fn work(&self, work: Vec<Work<Job>>) {
        for group in groups(work, |w| w.id.content.size) {
            let results = self.files.run(group);
            let mut server = self.core();
            results.into_iter().for_each(|(id, done)| server.finish(id, done));
            drop(server);
            self.finished.notify_all();
        }
    }

    /// Waits for the disk, but not with the lock.
    fn sync(&self, after: u64) -> Answer<()> {
        let _one = self.syncing.lock().unwrap_or_else(PoisonError::into_inner);
        let (commits, journal) = {
            let server = self.core();
            if server.is_synced(after) {
                return Ok(());
            }
            (server.commits(), server.disk.journal())
        };
        if let Some(journal) = &journal {
            // `finish_sync` notices a failure and tries another way.
            drop(journal.sync());
        }
        self.with_core(|server| {
            server.disk.finish_sync(journal.as_ref())?;
            server.db_synced(commits);
            Ok(())
        })
    }

    fn device(&self, headers: &HeaderMap) -> Answer<u32> {
        let token = headers.get(header::AUTHORIZATION).and_then(|v| v.to_str().ok()?.strip_prefix("Bearer "));
        devices::find(&self.folder, token.unwrap_or_default()).map_err(broken)?.ok_or(StatusCode::UNAUTHORIZED)
    }

    fn exchange(self: &Arc<Self>, device: u32, body: &[u8]) -> Answer<Vec<u8>> {
        let envelope: Envelope = postcard::from_bytes(body).map_err(|_| StatusCode::BAD_REQUEST)?;
        if envelope.requests.iter().filter(|r| is_list(r)).count() > MAX_LISTS {
            return Err(StatusCode::BAD_REQUEST);
        }
        for request in &envelope.requests {
            let work = self.with_core(|server| server.begin(true, device, request))?;
            if !work.is_empty() {
                let app = self.clone();
                tokio::task::spawn_blocking(move || app.work(work));
            }
        }
        let working = |server: &mut Server<Disk>| envelope.requests.iter().any(|r| server.is_working(device, r));
        drop(self.finished.wait_timeout_while(self.core(), self.patience, working));
        let origin = Origin { device, time: now() };
        let answer = self.with_core(|server| server.exchange(self.id, true, origin, envelope))?;
        if answer.after > 0 {
            self.sync(answer.after)?;
        }
        let bytes = postcard::to_stdvec(&answer.content).map_err(|e| broken(io::Error::other(e)))?;
        zstd::bulk::compress(&bytes, COMPRESSION).map_err(broken)
    }

    fn read(&self, body: &[u8]) -> Answer<Vec<u8>> {
        let request: ReadRequest = postcard::from_bytes(body).map_err(|_| StatusCode::BAD_REQUEST)?;
        if request.part >= parts::count(request.content.size) {
            return Err(StatusCode::NOT_FOUND);
        }
        if !self.reader.has_version(request.node, request.content) {
            return Err(StatusCode::NOT_FOUND);
        }
        let part = self.files.read_part(&request).map_err(broken)?;
        postcard::to_stdvec(&part).map_err(|e| broken(io::Error::other(e)))
    }

    fn versions(&self, body: &[u8]) -> Answer<Vec<u8>> {
        let VersionsRequest { node } = postcard::from_bytes(body).map_err(|_| StatusCode::BAD_REQUEST)?;
        let versions = self.reader.versions(node, MAX_VERSIONS);
        postcard::to_stdvec(&versions).map_err(|e| broken(io::Error::other(e)))
    }
}

async fn blocking(work: impl FnOnce() -> Answer<Vec<u8>> + Send + 'static) -> Answer<Vec<u8>> {
    tokio::task::spawn_blocking(work).await.unwrap_or(Err(StatusCode::INTERNAL_SERVER_ERROR))
}

async fn exchange(State(app): State<Arc<App>>, headers: HeaderMap, body: Bytes) -> Answer<Vec<u8>> {
    blocking(move || app.exchange(app.device(&headers)?, &body)).await
}

async fn read(State(app): State<Arc<App>>, headers: HeaderMap, body: Bytes) -> Answer<Vec<u8>> {
    blocking(move || {
        app.device(&headers)?;
        app.read(&body)
    })
    .await
}

async fn versions(State(app): State<Arc<App>>, headers: HeaderMap, body: Bytes) -> Answer<Vec<u8>> {
    blocking(move || {
        app.device(&headers)?;
        app.versions(&body)
    })
    .await
}

async fn wait(State(app): State<Arc<App>>, headers: HeaderMap, body: Bytes) -> Answer<Vec<u8>> {
    let mut last_change = app.last_change.subscribe();
    blocking(move || app.device(&headers).map(|_| Vec::new())).await?;
    let WaitRequest { known } = postcard::from_bytes(&body).map_err(|_| StatusCode::BAD_REQUEST)?;
    let seq = match timeout(LONGEST_WAIT, last_change.wait_for(|seq| *seq != known)).await {
        Ok(Ok(seq)) => *seq,
        Ok(Err(_)) | Err(_) => known,
    };
    postcard::to_stdvec(&seq).map_err(|e| broken(io::Error::other(e)))
}

/// Refuses clients of another version before anything of theirs is read.
async fn check_protocol(request: Request, next: Next) -> Response {
    let version = request.headers().get(PROTOCOL_HEADER).and_then(|v| v.to_str().ok()?.parse().ok());
    let mut response =
        if version == Some(PROTOCOL) { next.run(request).await } else { StatusCode::UPGRADE_REQUIRED.into_response() };
    response.headers_mut().insert(PROTOCOL_HEADER, HeaderValue::from(PROTOCOL));
    response
}

/// Serves until the process ends.
pub async fn serve(folder: &Path, listener: tokio::net::TcpListener) -> io::Result<()> {
    let mut disk = Disk::open(folder)?;
    let id = disk.identity()?;
    let mut run_id = Id::default();
    getrandom::fill(&mut run_id).map_err(io::Error::other)?;
    let server = Server::start(disk, Limits::default(), run_id);
    let server = server.map_err(|_| io::Error::other("the database can't be read"))?;
    let app = Arc::new(App::new(folder, id, server)?);
    let router = Router::new()
        .route("/exchange", post(exchange))
        .route("/read", post(read))
        .route("/versions", post(versions))
        .route("/wait", post(wait))
        .layer(DefaultBodyLimit::max(MAX_REQUEST))
        .layer(from_fn(check_protocol))
        .with_state(app);
    axum::serve(listener, router).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use holdall_core::disk::{Database, Stopped};
    use holdall_core::protocol::{
        Action, Attributes, Change, ChangeId, Content, Kind, NodeId, Outcome, ROOT, Reply, Response,
    };
    use holdall_core::server::ServerWrite;
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::time::Instant;

    #[test]
    fn a_crashed_request_does_not_stop_the_others() {
        let folder = std::env::temp_dir().join(format!("holdall-crash-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&folder);
        let mut disk = Disk::open(&folder).unwrap();
        let id = disk.identity().unwrap();
        let app = App::new(&folder, id, Server::start(disk, Limits::default(), [1; 16]).unwrap()).unwrap();
        let crash = catch_unwind(AssertUnwindSafe(|| {
            let _server = app.core();
            panic!("on purpose");
        }));
        assert!(crash.is_err() && app.core.is_poisoned());
        assert_eq!(app.core().state().seq, 0);
        assert!(!app.core.is_poisoned());
        std::fs::remove_dir_all(&folder).unwrap();
    }

    /// The change may have reached the database before something failed.
    #[test]
    fn others_hear_of_changes_from_failed_requests() {
        let folder = std::env::temp_dir().join(format!("holdall-failed-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&folder);
        let mut disk = Disk::open(&folder).unwrap();
        let id = disk.identity().unwrap();
        let app = App::new(&folder, id, Server::start(disk, Limits::default(), [1; 16]).unwrap()).unwrap();
        let mut news = app.last_change.subscribe();
        let failed: Answer<()> = app.with_core(|server| {
            server.disk.commit(&[ServerWrite::Counters { seq: 7, next_node: 1 }])?;
            Err(Stopped)
        });
        assert_eq!(failed, Err(StatusCode::INTERNAL_SERVER_ERROR));
        assert_eq!(app.core().state().seq, 7);
        assert!(news.has_changed().unwrap(), "clients wait although there is news");
        assert_eq!(*news.borrow_and_update(), 7);
        app.with_core(|_| Ok(())).unwrap();
        assert!(!news.has_changed().unwrap(), "woke everyone up for nothing");
        std::fs::remove_dir_all(&folder).unwrap();
    }

    #[test]
    fn small_ones_do_not_wait_for_large_ones() {
        let grouped = |sizes: &[u64]| groups(sizes.to_vec(), |size| *size);
        assert_eq!(grouped(&[]), [[0u64; 0]; 0]);
        assert_eq!(grouped(&[GROUP * 9, 2, GROUP * 5, 1]), [vec![1, 2], vec![GROUP * 5], vec![GROUP * 9]]);
        assert_eq!(grouped(&[GROUP / 2; 3]), [vec![GROUP / 2; 2], vec![GROUP / 2]]);
        assert_eq!(grouped(&[GROUP - 1, 1, 0]), [[0, 1, GROUP - 1]]);
    }

    const CONTENT: &[u8] = b"content";

    fn start(name: &str) -> Arc<App> {
        let folder = std::env::temp_dir().join(format!("holdall-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&folder);
        let mut disk = Disk::open(&folder).unwrap();
        let id = disk.identity().unwrap();
        Arc::new(App::new(&folder, id, Server::start(disk, Limits::default(), [1; 16]).unwrap()).unwrap())
    }

    fn exchange(app: &Arc<App>, device: u32, request: protocol::Request) -> Answer<Option<Response>> {
        let (installation, requests) = ([device as u8; 16], vec![request]);
        let envelope = Envelope { installation, server: None, reached: None, next_change: 9, requests };
        let reply = app.exchange(device, &postcard::to_stdvec(&envelope).unwrap())?;
        let reply = postcard::from_bytes(&zstd::decode_all(reply.as_slice()).unwrap()).unwrap();
        let Reply::Ok { mut responses, .. } = reply else { panic!("stopped") };
        Ok(responses.pop())
    }

    /// Sends content and returns the request that uses it for a file.
    fn upload(app: &Arc<App>) -> protocol::Request {
        let content = Content::of(CONTENT);
        exchange(app, 1, protocol::Request::Part { content, offset: 0, bytes: CONTENT.into() }).unwrap();
        let (kind, attributes) = (Kind::File, Attributes::default());
        let action = Action::Create { parent: ROOT, name: "a".into(), kind, content: Some(content), attributes };
        let (id, node) = (ChangeId { device: 1, number: 1 }, NodeId { device: 1, number: 1 });
        protocol::Request::Commit { changes: vec![Change { id, node, action }] }
    }

    #[test]
    fn opening_files_does_not_wait_for_changes() {
        let app = start("opening");
        let commit = upload(&app);
        let work = app.core().begin(true, 1, &commit).unwrap();
        app.work(work);
        let answer = exchange(&app, 1, commit).unwrap();
        assert!(matches!(answer, Some(Response::Results(r)) if matches!(r[0].1, Outcome::Done(_))));
        let (node, content) = (NodeId { device: 1, number: 1 }, Content::of(CONTENT));
        // As if storing a change took very long.
        let storing = app.core();
        let (answer, answers) = std::sync::mpsc::channel();
        let asking = app.clone();
        std::thread::spawn(move || {
            let request = ReadRequest { node, content, part: 0, from: 0, len: u32::MAX, known: Vec::new() };
            answer.send(asking.read(&postcard::to_stdvec(&request).unwrap())).unwrap();
            answer.send(asking.versions(&postcard::to_stdvec(&VersionsRequest { node }).unwrap())).unwrap();
        });
        let next = || answers.recv_timeout(Duration::from_secs(10)).expect("waits for the change").unwrap();
        let part: protocol::Part = postcard::from_bytes(&next()).unwrap();
        assert_eq!(part.bytes.unwrap(), CONTENT);
        assert_eq!(postcard::from_bytes::<Vec<Content>>(&next()).unwrap(), [content]);
        drop(storing);
        std::fs::remove_dir_all(&app.folder).unwrap();
    }

    #[test]
    fn nobody_waits_long_for_a_check() {
        let mut app = start("patience");
        // Much longer than a slow disk takes for the real work.
        let patience = Duration::from_secs(4);
        Arc::get_mut(&mut app).unwrap().patience = patience;
        let commit = upload(&app);
        let timed = |device, request| {
            let start = Instant::now();
            (exchange(&app, device, request).unwrap(), start.elapsed())
        };

        // As if this took very long.
        let work = app.core().begin(true, 1, &commit).unwrap();
        let (_, waited) = timed(2, protocol::Request::Feed { since: 0 });
        assert!(waited < patience, "waited for the check of another device");
        let (answer, waited) = timed(1, commit.clone());
        assert!(matches!(answer, Some(Response::Results(r)) if r[0].1 == Outcome::NeedContent));
        assert!(waited >= patience, "the client would ask all the time");

        // Whoever waits goes on at once.
        let (answer, waited) = std::thread::scope(|s| {
            let answer = s.spawn(|| timed(1, commit));
            std::thread::sleep(patience / 20);
            app.work(work);
            answer.join().unwrap()
        });
        assert!(matches!(answer, Some(Response::Results(r)) if matches!(r[0].1, Outcome::Done(_))));
        assert!(waited < patience, "waited longer than the check");
        std::fs::remove_dir_all(&app.folder).unwrap();
    }

    #[test]
    fn a_failed_check_is_an_error() {
        let app = start("unreadable");
        let commit = upload(&app);
        let work = app.core().begin(true, 1, &commit).unwrap();
        let uploads = || std::fs::read_dir(app.folder.join("uploads")).unwrap().map(|e| e.unwrap().path());
        // It can be opened but not read.
        for file in uploads() {
            std::fs::remove_file(&file).unwrap();
            std::os::unix::fs::symlink("/", file).unwrap();
        }
        app.work(work);
        assert_eq!(uploads().count(), 0, "something useless takes up space");
        assert_eq!(exchange(&app, 1, commit.clone()), Err(StatusCode::INTERNAL_SERVER_ERROR));
        assert!(matches!(exchange(&app, 1, commit), Ok(Some(Response::Results(r))) if r[0].1 == Outcome::NeedContent));
        let content = Content::of(CONTENT);
        let missing = exchange(&app, 1, protocol::Request::Offer { content });
        assert_eq!(missing, Ok(Some(Response::Missing { content, offsets: vec![0], compared: 0 })));
        std::fs::remove_dir_all(&app.folder).unwrap();
    }

    #[test]
    fn the_history_says_who_and_when() {
        let app = start("history");
        let commit = upload(&app);
        let work = app.core().begin(true, 1, &commit).unwrap();
        app.work(work);
        let before = now();
        let answer = exchange(&app, 1, commit);
        assert!(matches!(answer, Ok(Some(Response::Results(r))) if matches!(r[0].1, Outcome::Done(_))));
        let server = app.core();
        let history = "SELECT device, time FROM history";
        let (device, time): (u32, i64) =
            server.disk.lists().connection().query_row(history, [], |r| Ok((r.get(0)?, r.get(1)?))).unwrap();
        assert_eq!(device, 1);
        assert!((before..=now()).contains(&time), "{before} {time}");
        assert!(time > 1_790_000_000_000_000_000, "not in nanoseconds since 1970");
        drop(server);
        std::fs::remove_dir_all(&app.folder).unwrap();
    }

    #[test]
    fn nobody_waits_while_others_sync() {
        let app = start("syncing");
        let commit = upload(&app);
        exchange(&app, 2, protocol::Request::Feed { since: 0 }).unwrap();
        let work = app.core().begin(true, 1, &commit).unwrap();
        app.work(work);
        let news = app.last_change.subscribe();
        let stored = app.core().commits() + 2;
        // As if the disk took very long.
        let slow = app.syncing.lock().unwrap();
        std::thread::scope(|s| {
            let saving = s.spawn(|| exchange(&app, 1, commit));
            let new = s.spawn(|| exchange(&app, 3, protocol::Request::Feed { since: 0 }));
            while app.core().commits() < stored && !saving.is_finished() && !new.is_finished() {
                std::thread::sleep(Duration::from_millis(1));
            }
            let folder = NodeId { device: 1, number: 7 };
            for request in
                [protocol::Request::Feed { since: 0 }, protocol::Request::Folder { folder, after: String::new() }]
            {
                let answer = exchange(&app, 2, request).unwrap();
                assert!(matches!(answer, Some(Response::Feed { upto: 0, .. } | Response::Folder { .. })));
            }
            assert!(!saving.is_finished() && !new.is_finished(), "confirmed what a power cut can undo");
            assert!(!news.has_changed().unwrap(), "others hear of what a power cut can undo");
            drop(slow);
            // One of them syncs for both.
            let answer = saving.join().unwrap().unwrap();
            assert!(matches!(answer, Some(Response::Results(r)) if matches!(r[0].1, Outcome::Done(_))));
            assert!(matches!(new.join().unwrap(), Ok(Some(Response::Feed { .. }))));
        });
        assert!(news.has_changed().unwrap());
        assert!(app.core().is_synced(u64::MAX));
        assert!(app.core().disk.journal().is_some(), "the next sync would need the lock");
        std::fs::remove_dir_all(&app.folder).unwrap();
    }
}
