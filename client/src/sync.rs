//! Exchanges changes with the server in the background.

use crate::files::{BREAK, LONGEST_TURN, Shared};
use crate::remote::FIRST_REST;
use crate::status::{self, halted};
use crate::upload::Uploads;
use holdall_core::client::Unknown;
use holdall_core::parts::{Hash, PART, leaf, part_len};
use holdall_core::protocol::{Content, Envelope, Halt, LONGEST_WAIT, Reply, Request, Response, Seq};
use std::fs::File;
use std::io;
use std::iter::Peekable;
use std::ops::Range;
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::thread;
use std::time::{Duration, Instant};
use std::vec::IntoIter;

/// Sent at once, because all of it is lost when the connection breaks.
const MAX_MESSAGE: usize = 1024 * 1024;
/// Results handled before looking at the time.
const PORTION: usize = 20;
const PAUSE: Duration = Duration::from_secs(1);
const MAX_PAUSE: Duration = Duration::from_secs(5);
/// After syncing, the disk is left alone for this many times as long.
const REST: u32 = 4;
const LONGEST_REST: Duration = Duration::from_millis(250);
/// While someone else copies many files, news come together at this interval.
const GATHER: Duration = Duration::from_millis(100);

pub(crate) fn size(request: &Request) -> usize {
    match request {
        Request::Part { bytes, .. } => bytes.len() + 64,
        Request::Compare { hashes, .. } => size_of_val(hashes.as_slice()) + 64,
        // They stay together: some depend on each other.
        Request::Commit { changes } => changes.len() * 256,
        _ => 64,
    }
}

/// Splits a long answer, so that programs can get their turn in between.
fn in_portions(response: Response) -> Vec<Response> {
    let Response::Results(results) = response else { return vec![response] };
    let mut results = results.into_iter();
    let portion = || Some(results.by_ref().take(PORTION).collect::<Vec<_>>()).filter(|p| !p.is_empty());
    std::iter::from_fn(portion).map(Response::Results).collect()
}

/// Takes as much as fits into one message, but at least one request.
pub(crate) fn next_message(requests: &mut Peekable<IntoIter<Request>>, limit: usize) -> Vec<Request> {
    let mut message: Vec<Request> = requests.next().into_iter().collect();
    let mut bytes: usize = message.iter().map(size).sum();
    while let Some(request) = requests.next_if(|r| bytes + size(r) <= limit) {
        bytes += size(&request);
        message.push(request);
    }
    message
}

/// Like `next_message`, but also divides a part that is too large.
pub(crate) fn next_piece(requests: &mut Peekable<IntoIter<Request>>, limit: usize) -> Vec<Request> {
    match requests.peek_mut() {
        Some(Request::Part { content, offset, bytes }) if bytes.len() > limit => {
            let rest = bytes.split_off(limit);
            let piece = Request::Part { content: *content, offset: *offset, bytes: std::mem::replace(bytes, rest) };
            *offset += limit as u64;
            vec![piece]
        }
        _ => next_message(requests, limit),
    }
}

fn hash_parts(file: &Path, content: Content, parts: Range<u64>) -> io::Result<Vec<Hash>> {
    let file = File::open(file)?;
    let mut bytes = Vec::new();
    let hash = |part| {
        bytes.resize(part_len(content.size, part) as usize, 0);
        file.read_exact_at(&mut bytes, part * PART).map(|()| leaf(part, &bytes))
    };
    parts.map(hash).collect()
}

/// Whether the client can wait for something new, here or elsewhere.
fn is_up_to_date(announced: Option<Seq>, cursor: Seq, uploads: &Uploads) -> bool {
    announced == Some(cursor) && !uploads.changed
}

impl Shared {
    /// Lets the server find out which parts of changed files it has already.
    /// Programs can go on while they are read.
    fn compare_parts(&self) {
        let (wanted, pending) = {
            let state = self.lock();
            (state.client.to_compare(), state.client.disk.pending())
        };
        for (content, parts) in wanted {
            let hashes = hash_parts(&pending.path(content), content, parts);
            // Then it is sent completely, which also tells the user if it is gone.
            self.lock().client.compare(content, hashes.ok());
        }
    }

    pub(crate) fn send(&self, requests: Vec<Request>) -> Result<Seq, String> {
        let sent = self.try_send(requests);
        let mut state = self.lock();
        let was_connected = state.announced.is_some();
        state.announced = sent.as_ref().ok().copied();
        if !was_connected && sent.is_ok() {
            // `wait_for_news` can go on.
            self.changed.notify_all();
        }
        sent
    }

    fn try_send(&self, requests: Vec<Request>) -> Result<Seq, String> {
        let envelope = {
            let state = self.lock();
            let known = state.client.state();
            Envelope {
                installation: state.installation,
                server: state.server,
                reached: state.client.reached(),
                next_change: known.next_change,
                requests,
            }
        };
        let (server, position, responses) = match self.remote.exchange(&envelope)? {
            Reply::Ok { server, position, responses } => (server, position, responses),
            Reply::Halt(halt) => {
                let mut state = self.lock();
                let text = halted(&halt).into();
                if let Halt::ServerIsOlder(runs) = halt {
                    state.repair().map_err(|_| "local storage failed")?;
                    if state.client.server_restored(&runs).is_err() {
                        state.broken = true;
                    }
                } else {
                    state.halted = true;
                }
                return Err(text);
            }
        };
        let mut state = self.lock();
        state.halted = false;
        if state.server.is_none() {
            state.client.disk.db().set("server", &server).map_err(|e| e.to_string())?;
            state.server = Some(server);
        }
        state.repair().map_err(|_| "local storage failed")?;
        let before = state.changes();
        let mut handled = state.client.reach(position);
        let mut since = Instant::now();
        for portion in responses.into_iter().flat_map(in_portions) {
            if handled.is_ok() && since.elapsed() > LONGEST_TURN {
                drop(state);
                thread::sleep(BREAK);
                state = self.lock();
                state.repair().map_err(|_| "local storage failed")?;
                since = Instant::now();
            }
            handled = handled.and_then(|()| state.client.handle(portion));
        }
        let changed = state.changes() != before;
        state.broken = handled.is_err();
        drop(state);
        if changed {
            self.changed_elsewhere();
        }
        handled.map_err(|_| "local storage failed")?;
        Ok(position.seq)
    }

    /// Returns when to go on if there may be more to do.
    fn exchange(&self) -> Result<Option<Duration>, String> {
        self.finish_recovery()?;
        self.compare_parts();
        let start = Instant::now();
        let durable = {
            let mut state = self.lock();
            state.uploads.changed = false;
            state.client.is_durable()
        };
        let mut requests = self.save_all(true).map_err(|_| "local storage failed")?;
        // While a program saves many files, they are sent together. Otherwise
        // the disk would be busy only with syncing.
        let pause = if durable { Duration::ZERO } else { (start.elapsed() * REST).min(LONGEST_REST) };
        self.send_beside(&mut requests);
        let busy = requests.len() > 1;
        // Without news there is nothing to ask for.
        if let Some(Request::Feed { since }) = requests.first()
            && self.lock().announced == Some(*since)
        {
            requests.remove(0);
        }
        if requests.is_empty() {
            return Ok(None);
        }
        let mut requests = requests.into_iter().peekable();
        let mut seq = 0;
        while requests.peek().is_some() {
            seq = self.send(next_message(&mut requests, MAX_MESSAGE))?;
        }
        let client = &self.lock().client;
        Ok((busy || client.can_finish_recovery() || client.cursor() < seq).then_some(pause))
    }

    /// Fails if the first contact with the server does, which usually means a
    /// wrong address or token. Later the client also starts without a server.
    pub fn check_first_start(&self) -> io::Result<()> {
        if self.lock().server.is_none() {
            self.exchange().map_err(io::Error::other)?;
        }
        Ok(())
    }

    /// Fetches something before the rest of the list.
    pub fn find_out(&self, unknown: &Unknown) -> Result<(), String> {
        loop {
            let requests = {
                let state = self.lock();
                if state.client.state().recovery.is_some() {
                    return Err("the list of the restored server is still being received".into());
                }
                state.client.ask(unknown)
            };
            if requests.is_empty() {
                return Ok(());
            }
            self.send(requests)?;
        }
    }

    /// Lets the server tell when something has changed, and notices when the
    /// connection breaks. Should this fail, the server is asked every second.
    fn wait_for_news(&self) {
        while !self.ended.load(Ordering::Relaxed) {
            let state = self.lock();
            let Some(known) = state.announced else {
                drop(self.changed.wait_timeout(state, PAUSE));
                continue;
            };
            drop(state);
            let mut retry = self.remote.retry(PAUSE, PAUSE);
            let news = self.remote.wait(known);
            let mut state = self.lock();
            if let Ok(seq) = news {
                // Without a connection, only an exchange may say that there is one.
                state.announced = state.announced.and(Some(seq));
                drop(state);
                self.changed.notify_all();
                thread::sleep(GATHER);
            } else {
                state.announced = None;
                drop(state);
                self.changed.notify_all();
                self.remote.rest(&mut retry);
            }
        }
    }

    pub fn run_in_background(self: &Arc<Self>) {
        if let Err(e) = status::serve(self) {
            // Uploading matters more. Whoever asks is told that nothing runs.
            eprintln!("can't tell the status: {e}");
        }
        self.send_contents_in_background();
        self.read_ahead_in_background();
        let shared = self.clone();
        thread::spawn(move || shared.wait_for_news());
        let shared = self.clone();
        thread::spawn(move || {
            // Broken connections are noticed anyway, only later.
            eprintln!("can't hear about new networks: {}", shared.remote.watch_network());
        });
        let shared = self.clone();
        thread::spawn(move || {
            let mut retry = shared.remote.retry(FIRST_REST, MAX_PAUSE);
            let mut asked = Instant::now();
            while !shared.ended.load(Ordering::Relaxed) {
                if asked.elapsed() > LONGEST_WAIT {
                    // Whatever goes wrong with waiting, nothing is missed for long.
                    shared.lock().announced = None;
                    asked = Instant::now();
                }
                let result = shared.exchange();
                let mut state = shared.lock();
                state.problem = result.as_ref().err().cloned();
                let Ok(more) = result else {
                    drop(state);
                    shared.remote.rest(&mut retry);
                    continue;
                };
                retry = shared.remote.retry(FIRST_REST, MAX_PAUSE);
                if let Some(pause) = more {
                    drop(state);
                    thread::sleep(pause);
                } else if is_up_to_date(state.announced, state.client.cursor(), &state.uploads) {
                    drop(shared.changed.wait_timeout(state, PAUSE));
                }
            }
        });
        let shared = self.clone();
        thread::spawn(move || {
            while !shared.ended.load(Ordering::Relaxed) {
                thread::sleep(PAUSE);
                shared.upload_open_files();
            }
        });
        // Like a normal file system, everything reaches the disk soon.
        let shared = self.clone();
        thread::spawn(move || {
            let mut cleaned = shared.count_cache().map(|_| ());
            while !shared.ended.load(Ordering::Relaxed) {
                thread::sleep(PAUSE);
                let _ = shared.flush();
                shared.save_downloads();
                let result = shared.clean_cache();
                if let (Ok(()), Err(e)) = (&cleaned, &result) {
                    eprintln!("can't clean up the cache: {e}");
                }
                cleaned = result;
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use holdall_core::protocol::{Action, Change, ChangeId, ROOT};

    #[test]
    fn nothing_new_is_left_waiting() {
        let mut uploads = Uploads::default();
        assert!(is_up_to_date(Some(5), 5, &uploads));
        assert!(!is_up_to_date(Some(6), 5, &uploads));
        assert!(!is_up_to_date(None, 5, &uploads), "the server must be asked");
        // It may have arrived after looking for the next parts, and nobody would
        // tell again.
        uploads.changed = true;
        assert!(!is_up_to_date(Some(5), 5, &uploads));
    }

    #[test]
    fn messages_have_a_limited_size() {
        let part = |size| Request::Part { content: Content::of(b""), offset: 0, bytes: vec![0; size] };
        let counts = |requests: Vec<Request>| {
            let mut requests = requests.into_iter().peekable();
            let mut counts = Vec::new();
            // Limited, in case it never takes any.
            while requests.peek().is_some() && counts.len() < 10 {
                counts.push(next_message(&mut requests, MAX_MESSAGE).len());
            }
            counts
        };
        let half = MAX_MESSAGE / 2;
        assert_eq!(counts(vec![part(half - 64), part(half - 64)]), [2]);
        assert_eq!(counts(vec![part(half - 64), part(half - 63)]), [1, 1]);
        assert_eq!(counts(vec![part(half), part(half), part(10)]), [1, 2]);
        assert_eq!(counts(vec![part(1000), part(1000), part(1000), part(1000)]), [4]);
        // Over slow connections, parts are divided.
        let content = Content::of(b"");
        let part = |offset: u64, bytes: &[u8]| Request::Part { content, offset, bytes: bytes.into() };
        let all = vec![part(5, &[7; 250]), part(0, &[8; 100]), Request::Offer { content }];
        let mut all = all.into_iter().peekable();
        let pieces: Vec<_> = (0..4).map(|_| next_piece(&mut all, 100)).collect();
        let expected = [(5, [7; 100].as_slice()), (105, &[7; 100]), (205, &[7; 50]), (0, &[8; 100])];
        assert_eq!(pieces, expected.map(|(offset, bytes)| vec![part(offset, bytes)]));
        assert_eq!(next_piece(&mut all, 100), [Request::Offer { content }]);
        let part = |size| Request::Part { content, offset: 0, bytes: vec![0; size] };
        // Too large for any message, so it is sent alone.
        assert_eq!(counts(vec![part(2 * MAX_MESSAGE), part(10)]), [1, 1]);

        let compare = |count| {
            let (content, node) = (Content::of(b""), ROOT);
            Request::Compare { content, node, first: 0, hashes: vec![Hash::default(); count] }
        };
        let most = (half - 64) / size_of::<Hash>();
        assert_eq!(counts(vec![compare(most), compare(most)]), [2]);
        assert_eq!(counts(vec![compare(most), compare(most + 1)]), [1, 1]);

        let commit = |count| {
            let change =
                |_| Change { id: ChangeId { device: 1, number: 1 }, node: ROOT, action: Action::Delete { base: 0 } };
            Request::Commit { changes: (0..count).map(change).collect() }
        };
        assert_eq!(counts(vec![commit(5000), Request::Feed { since: 1 }]), [1, 1]);
        assert_eq!(counts(vec![commit(4), Request::Feed { since: 1 }]), [2]);
    }
}
