use crate::Rng;
use crate::tables::{ClientTables, ServerTables, Tables};
use holdall_core::client::Client;
use holdall_core::disk::{ClientDisk, Database, Done, Result, ServerDisk, Stopped};
use holdall_core::parts::{Hash, leaf};
use holdall_core::protocol::{Content, Envelope, Id, Reply, Request, Response};
use holdall_core::server::{Answer, Origin, Server, Work};
use std::collections::BTreeMap;

/// Tiny, so that short contents have several.
pub const PART: u64 = 5;
/// Bytes at an offset.
type Written = (u64, Vec<u8>);
const SERVER: Id = [9; 16];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Crash {
    /// Only the process ends; everything written stays.
    Process,
    /// Everything not synced may be lost or damaged.
    Power,
}

impl Crash {
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Process => "killed",
            Self::Power => "power cut",
        }
    }
}

#[derive(Clone)]
struct Stored {
    bytes: Vec<u8>,
    synced: bool,
}

#[derive(Clone)]
pub struct SimDisk<T: Tables> {
    durable: T,
    /// Includes what is not synced yet.
    current: T,
    unsynced: Vec<Vec<T::Write>>,
    /// How many commits there were, and how many of them are durable.
    synced: usize,
    contents: BTreeMap<Content, Stored>,
    /// What a client keeps of confirmed content.
    pub cache: BTreeMap<Content, Vec<u8>>,
    /// What `note_missing` was told.
    pub missing: Vec<(String, Content)>,
    parts: BTreeMap<(u32, Content), Vec<Written>>,
    /// The hashes of the parts of what the server has stored.
    known: BTreeMap<Content, Vec<Hash>>,
    /// How many parts were taken over from older versions.
    pub copied_parts: usize,
    /// Stops at this many more operations.
    fuse: Option<usize>,
}

impl<T: Tables> Default for SimDisk<T> {
    fn default() -> Self {
        Self {
            durable: T::default(),
            current: T::default(),
            unsynced: Vec::new(),
            synced: 0,
            contents: BTreeMap::new(),
            cache: BTreeMap::new(),
            missing: Vec::new(),
            parts: BTreeMap::new(),
            known: BTreeMap::new(),
            copied_parts: 0,
            fuse: None,
        }
    }
}

impl<T: Tables> SimDisk<T> {
    pub fn arm(&mut self, operations: usize) {
        self.fuse = Some(operations);
    }

    pub fn disarm(&mut self) {
        self.fuse = None;
    }

    pub fn crash(&mut self, crash: Crash, rng: &mut Rng) {
        self.fuse = None;
        // Unfinished uploads are worthless after a restart.
        self.parts.clear();
        if crash == Crash::Process {
            return;
        }
        let kept = rng.below(self.unsynced.len() + 1);
        for writes in self.unsynced.drain(..).take(kept) {
            writes.iter().for_each(|w| self.durable.write(w));
        }
        self.synced += kept;
        self.current = self.durable.clone();
        self.contents.retain(|_, c| {
            if !c.synced {
                match rng.below(4) {
                    0 => return false,
                    1 => c.bytes.truncate(rng.below(c.bytes.len() + 1)),
                    2 => c.bytes.iter_mut().for_each(|b| *b = 0),
                    _ => {}
                }
                c.synced = true;
            }
            true
        });
    }

    pub fn commits(&self) -> usize {
        self.synced + self.unsynced.len()
    }

    /// Syncs only these first commits, as if the others came too late.
    pub fn sync_first(&mut self, commits: usize) -> Result<()> {
        self.step()?;
        let writes = self.unsynced.drain(..commits.saturating_sub(self.synced));
        writes.flatten().for_each(|w| self.durable.write(&w));
        self.synced = self.synced.max(commits);
        Ok(())
    }

    /// Makes cached content pending content again, if it is here.
    pub fn restore(&mut self, content: Content) -> bool {
        if self.peek(content).is_none_or(|b| Content::of(b) != content) {
            let cached = self.cache.get(&content).filter(|b| Content::of(b) == content).cloned();
            let Some(bytes) = cached else { return false };
            self.store(bytes);
        }
        true
    }

    /// Looks at stored content without counting as an operation.
    pub fn peek(&self, content: Content) -> Option<&[u8]> {
        self.contents.get(&content).map(|c| c.bytes.as_slice())
    }

    /// As if the disk had failed long after everything was synced.
    pub fn damage(&mut self, content: Content) {
        let bytes = &mut self.contents.get_mut(&content).expect("only what exists can be damaged").bytes;
        bytes.iter_mut().for_each(|b| *b ^= 1);
    }

    /// Whether a power cut could still damage this content.
    pub fn is_at_risk(&self, content: Content) -> bool {
        self.contents.get(&content).is_some_and(|c| !c.synced)
    }

    fn step(&mut self) -> Result<()> {
        match &mut self.fuse {
            Some(0) => Err(Stopped),
            Some(n) => {
                *n -= 1;
                Ok(())
            }
            None => Ok(()),
        }
    }

    fn store(&mut self, bytes: Vec<u8>) -> Content {
        let content = Content::of(&bytes);
        // Files are replaced by renaming, so an intact copy stays intact.
        if self.contents.get(&content).is_none_or(|c| c.bytes != bytes) {
            self.contents.insert(content, Stored { bytes, synced: false });
        }
        content
    }
}

impl<T: Tables> Database for SimDisk<T> {
    type State = T::State;
    type Write = T::Write;
    type Lists = T;

    fn load(&mut self) -> Result<T::State> {
        self.step()?;
        Ok(self.current.state().clone())
    }

    fn lists(&self) -> &T {
        &self.current
    }

    fn commit(&mut self, writes: &[T::Write]) -> Result<()> {
        self.step()?;
        writes.iter().for_each(|w| self.current.write(w));
        self.unsynced.push(writes.to_vec());
        Ok(())
    }

    fn sync_db(&mut self) -> Result<()> {
        self.sync_first(self.commits())
    }
}

impl ClientDisk for SimDisk<ClientTables> {
    type Source = Vec<u8>;

    fn put_content(&mut self, source: Vec<u8>) -> Result<Content> {
        self.step()?;
        Ok(self.store(source))
    }

    fn sync_contents(&mut self, contents: &[Content]) -> Result<()> {
        for content in contents {
            self.step()?;
            self.contents.get_mut(content).expect("syncing content that does not exist").synced = true;
        }
        Ok(())
    }

    fn is_intact(&mut self, content: Content) -> Result<bool> {
        self.step()?;
        Ok(self.peek(content).is_some_and(|b| Content::of(b) == content))
    }

    fn read_content(&mut self, content: Content, offset: u64, len: u64) -> Result<Option<Vec<u8>>> {
        self.step()?;
        Ok(self.peek(content).and_then(|b| b.get(offset as usize..(offset + len) as usize)).map(<[u8]>::to_vec))
    }

    fn delete_content(&mut self, content: Content, unsent: bool) -> Result<()> {
        self.step()?;
        if let Some(stored) = self.contents.remove(&content).filter(|_| !unsent) {
            self.cache.insert(content, stored.bytes);
        }
        Ok(())
    }

    fn list_contents(&mut self) -> Result<Vec<Content>> {
        self.step()?;
        Ok(self.contents.keys().copied().collect())
    }

    fn note_missing(&mut self, files: &[(String, Content)]) -> Result<()> {
        self.step()?;
        self.missing.extend_from_slice(files);
        Ok(())
    }
}

/// What the server does while other requests go on.
pub enum Job {
    Copy { device: u32, content: Content, old: Content, first: u64, hashes: Vec<Hash> },
    Check { content: Content, bytes: Vec<u8> },
}

impl ServerDisk for SimDisk<ServerTables> {
    type Job = Job;

    fn put_part(&mut self, device: u32, content: Content, offset: u64, bytes: &[u8]) -> Result<()> {
        self.step()?;
        self.parts.entry((device, content)).or_default().push((offset, bytes.to_vec()));
        Ok(())
    }

    fn copy_parts(
        &mut self,
        device: u32,
        content: Content,
        old: Content,
        first: u64,
        hashes: Vec<Hash>,
    ) -> Result<Job> {
        self.step()?;
        Ok(Job::Copy { device, content, old, first, hashes })
    }

    fn check_upload(&mut self, device: u32, content: Content) -> Result<Job> {
        self.step()?;
        let parts = self.parts.remove(&(device, content)).unwrap_or_default();
        // Later ones replace what is there, as in a file.
        let mut all = Vec::new();
        for (offset, bytes) in parts {
            let end = offset as usize + bytes.len();
            all.resize(end.max(all.len()), 0);
            all[end - bytes.len()..end].copy_from_slice(&bytes);
        }
        Ok(Job::Check { content, bytes: all })
    }
}

impl SimDisk<ServerTables> {
    fn run(&mut self, job: Job) -> Result<Done> {
        self.step()?;
        match job {
            Job::Copy { device, content, old, first, hashes } => {
                // The hashes were calculated when it was stored, so they don't
                // tell whether it was damaged since.
                let known = self.known.get(&old).cloned().unwrap_or_default();
                let now = self.peek(old).unwrap_or_default().to_vec();
                let mut copied = Vec::new();
                for (part, hash) in (first..).zip(&hashes) {
                    if known.get(part as usize) == Some(hash)
                        && let Some(bytes) = now.chunks(PART as usize).nth(part as usize)
                    {
                        self.parts.entry((device, content)).or_default().push((part * PART, bytes.to_vec()));
                        copied.push(part);
                    }
                }
                self.copied_parts += copied.len();
                Ok(Done::Copied(copied))
            }
            Job::Check { content, bytes } => {
                let matches = Content::of(&bytes) == content;
                if matches {
                    self.known.insert(content, leaves(&bytes));
                    self.store(bytes);
                    self.step()?;
                    self.contents.get_mut(&content).expect("just stored").synced = true;
                }
                Ok(Done::Checked(matches))
            }
        }
    }
}

/// Does work that a request has begun.
pub fn work(server: &mut Server<SimDisk<ServerTables>>, work: Work<Job>) -> Result<()> {
    let done = server.disk.run(work.job)?;
    server.finish(work.id, Ok(done));
    Ok(())
}

/// Sends one request, without waiting for anything.
pub fn ask(
    server: &mut Server<SimDisk<ServerTables>>,
    may_write: bool,
    device: u32,
    request: Request,
) -> Result<Answer<Option<Response>>> {
    let installation = device.to_le_bytes().repeat(4).try_into().expect("16 bytes");
    let requests = vec![request];
    // Messages may be old here, which real connections prevent.
    let envelope = Envelope { installation, server: None, reached: None, next_change: u64::MAX, requests };
    let Answer { content, after } =
        server.exchange(SERVER, may_write, Origin { device, time: i64::from(device) }, envelope)?;
    match content {
        Reply::Ok { mut responses, .. } => Ok(Answer { content: responses.pop(), after }),
        Reply::Halt(halt) => panic!("stopped: {halt:?}"),
    }
}

/// Makes everything durable that the server has stored.
pub fn sync(server: &mut Server<SimDisk<ServerTables>>) -> Result<()> {
    server.disk.sync_db()?;
    server.db_synced(server.commits());
    Ok(())
}

/// Handles a request with all of its work, as if nobody else was there.
pub fn handle(
    server: &mut Server<SimDisk<ServerTables>>,
    may_write: bool,
    device: u32,
    request: Request,
) -> Result<Option<Response>> {
    for begun in server.begin(may_write, device, &request)? {
        work(server, begun)?;
    }
    let answer = ask(server, may_write, device, request)?;
    sync(server)?;
    Ok(answer.content)
}

fn leaves(bytes: &[u8]) -> Vec<Hash> {
    (0..).zip(bytes.chunks(PART as usize)).map(|(part, bytes)| leaf(part, bytes)).collect()
}

/// Gives the client the hashes it needs next. Now and then, the content can't
/// be read.
pub fn compare_parts(client: &mut Client<SimDisk<ClientTables>>, rng: &mut Rng) {
    for (content, parts) in client.to_compare() {
        let known = client.disk.peek(content).filter(|_| !rng.percent(10)).map(leaves);
        client.compare(content, known.and_then(|k| Some(k.get(parts.start as usize..parts.end as usize)?.to_vec())));
    }
}
