//! Content that is fetched in parts, as programs read it.

use crate::cache::LEFT_BY_DOWNLOADS;
use crate::files::{Shared, State, errno};
use crate::line::MOST;
use fuser::Errno;
use holdall_core::parts::{PART, Parts, PartsDisk, count, is_part, leaf, part_len, save, save_and_free};
use holdall_core::protocol::{Content, NodeId, ReadRequest};
use holdall_storage::create_new;
use rustix::fs::FallocateFlags;
use std::collections::BTreeSet;
use std::fs::{self, File};
use std::io::{self, Write};
use std::ops::RangeInclusive;
use std::os::unix::fs::FileExt;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock, RwLock, RwLockReadGuard};
use std::thread;

/// Parts fetched ahead when a program reads without skipping: a few times as many
/// as the connection takes at once. Programs read in order, so a single late one
/// stops them, and meanwhile there must be enough to do.
const AHEAD: u64 = 4;
/// At least on slow connections. A jump makes them useless.
const FEW_AHEAD: u64 = 8;
/// How many old versions are searched for equal parts. Several help if the last
/// ones are only here in part.
const MAX_OLD: usize = 4;

pub struct Download {
    pub content: Content,
    /// A file that has, or once had, this content.
    node: NodeId,
    /// Older versions that are here, perhaps only in part.
    old: OnceLock<Vec<Content>>,
    pub file: Arc<File>,
    /// Says which parts of the file are there.
    known: PathBuf,
    progress: Mutex<Progress>,
    arrived: Condvar,
    /// Held while bytes are read, so their parts can't be freed.
    reading: RwLock<()>,
    /// Held while saving, so nothing older is saved later.
    saving: Mutex<()>,
}

struct Progress {
    parts: Parts,
    loading: BTreeSet<u64>,
    /// Those of them that a program waits for by now.
    awaited: BTreeSet<u64>,
    /// To be fetched ahead, but nobody has begun yet.
    queued: BTreeSet<u64>,
    /// Missing parts whose space may be in use after a failed write. ext4 never
    /// makes such space readable, even if writing it again succeeds.
    spoiled: BTreeSet<u64>,
    failed_syncs: u64,
    /// The last part a program has read.
    last: Option<u64>,
    /// Grows while a program reads without skipping.
    ahead: u64,
    /// How many need everything. Dropping parts would be in vain.
    whole: usize,
    /// It was moved to the cache, so nothing must be remembered any more.
    finished: bool,
}

impl Progress {
    /// Parts to drop: behind the reader first, then the ones furthest ahead.
    fn unwanted(&self, count: usize) -> Vec<u64> {
        let at = self.last.unwrap_or(0);
        let behind = 1..at.saturating_sub(1);
        let ahead = (at + self.ahead.max(FEW_AHEAD) + 1..self.parts.count()).rev();
        // Opening needs the first part.
        behind.chain(ahead).filter(|p| self.parts.has(*p)).take(count).collect()
    }

    /// A program reads these parts now. Returns what to fetch besides the first
    /// one: the others, and what it may need next, which is at most `most`.
    fn note_read(&mut self, first: u64, last: u64, most: u64) -> Vec<u64> {
        // The kernel may ask for neighbouring parts in any order, 1 MB at once.
        let before = self.last.filter(|l| first + FEW_AHEAD >= *l && first <= l + 1);
        match before {
            Some(l) if last > l => self.ahead = (self.ahead * 2).clamp(1, most),
            Some(_) => {}
            None => {
                self.ahead = 0;
                self.queued.clear();
            }
        }
        let newest = before.map_or(last, |l| l.max(last));
        self.last = Some(newest);
        let next = newest + 1..(newest + 1 + self.ahead).min(self.parts.count());
        let wanted = (first + 1..=last).chain(next).filter(|p| !self.parts.has(*p) && !self.loading.contains(p));
        wanted.filter(|p| self.queued.insert(*p)).collect()
    }
}

impl PartsDisk for Download {
    type Error = io::Error;

    /// Only called while `saving` is held.
    fn sync_parts(&self) -> io::Result<()> {
        let syncing = self.progress().parts.unsynced();
        let result = self.file.sync_data();
        let mut progress = self.progress();
        if result.is_ok() {
            progress.parts.synced(&syncing);
        } else {
            let lost = progress.parts.sync_failed();
            progress.spoiled.extend(lost);
            progress.failed_syncs += 1;
        }
        result
    }

    fn save_known(&self, known: &[u8]) -> io::Result<()> {
        let new = self.known.with_extension("new");
        let mut file = create_new(&new)?;
        file.write_all(known)?;
        file.sync_all()?;
        fs::rename(new, &self.known)?;
        File::open(self.known.parent().expect("it is in a folder"))?.sync_all()
    }

    fn free(&self, parts: &[u64]) -> io::Result<()> {
        let how = FallocateFlags::PUNCH_HOLE | FallocateFlags::KEEP_SIZE;
        parts.chunk_by(|a, b| a + 1 == *b).try_for_each(|run| {
            let start = run.first().map_or(0, |part| part * PART);
            Ok(rustix::fs::fallocate(&*self.file, how, start, run.len() as u64 * PART)?)
        })
    }
}

impl Download {
    fn progress(&self) -> MutexGuard<'_, Progress> {
        self.progress.lock().expect("never held while failing")
    }

    pub fn has(&self, part: u64) -> bool {
        self.progress().parts.has(part)
    }

    /// Makes sure that these parts are here and stay as long as the result.
    fn hold(
        &self,
        parts: RangeInclusive<u64>,
        need: impl Fn(u64) -> io::Result<()>,
    ) -> io::Result<RwLockReadGuard<'_, ()>> {
        loop {
            parts.clone().try_for_each(&need)?;
            let reading = self.reading.read().expect("never held while failing");
            if parts.clone().all(|part| self.has(part)) {
                return Ok(reading);
            }
            // Dropped in between, so once more.
        }
    }

    fn save(&self) -> io::Result<()> {
        let _one = self.saving.lock().expect("never held while failing");
        let known = {
            let mut progress = self.progress();
            if progress.finished { None } else { progress.parts.begin_save() }
        };
        let Some(known) = known else { return Ok(()) };
        let saved = save(self, &known);
        let mut progress = self.progress();
        match saved {
            Ok(()) => progress.parts.saved(known),
            Err(_) => progress.parts.save_failed(),
        }
        saved
    }

    /// Frees the space of a missing part.
    fn free_spoiled(&self, part: u64) -> io::Result<()> {
        let _one = self.saving.lock().expect("never held while failing");
        let known = self.progress().parts.begin_forget(part);
        if let Some(known) = known {
            self.save_known(&known)?;
            self.progress().parts.saved(known);
        }
        // Programs that saw it before may still be reading it.
        drop(self.reading.write().expect("never held while failing"));
        self.free(&[part])
    }

    /// Frees about this much, first what the program has read already.
    pub fn drop_parts(&self, bytes: u64) -> io::Result<u64> {
        let _one = self.saving.lock().expect("never held while failing");
        let (parts, known) = {
            let mut progress = self.progress();
            if progress.whole > 0 || progress.parts.is_complete() {
                return Ok(0);
            }
            let unwanted = progress.unwanted(bytes.div_ceil(PART) as usize);
            for part in &unwanted {
                progress.parts.remove(*part);
                // Nobody may fetch it again before its space is freed.
                progress.loading.insert(*part);
            }
            (unwanted, progress.parts.begin_save())
        };
        // Programs that saw these parts before may still be reading them.
        drop(self.reading.write().expect("never held while failing"));
        let freed = known.as_ref().map_or(Ok(()), |known| save_and_free(self, known, &parts));
        let mut progress = self.progress();
        parts.iter().for_each(|p| {
            progress.loading.remove(p);
        });
        match (&freed, known) {
            (Ok(()), Some(known)) => progress.parts.saved(known),
            (Ok(()), None) => {}
            (Err(_), _) => {
                progress.parts.save_failed();
                // Some may never have been synced, and now never will be.
                progress.spoiled.extend(&parts);
            }
        }
        drop(progress);
        self.arrived.notify_all();
        freed.map(|()| parts.len() as u64 * PART)
    }
}

impl State {
    /// Finds or starts the download of content that isn't here completely.
    pub fn download(&mut self, node: NodeId, content: Content) -> io::Result<Arc<Download>> {
        if let Some(download) = self.downloads.get(&content) {
            return Ok(download.clone());
        }
        let (file, known, saved) = self.client.disk.store.open_download(content)?;
        // Writing may have failed shortly before the last end of the client.
        let resumed = saved.is_some();
        let parts = Parts::new(content.size, saved);
        let missing: Vec<u64> = (0..parts.count()).filter(|p| !parts.has(*p)).collect();
        let progress = Progress {
            parts,
            loading: BTreeSet::new(),
            awaited: BTreeSet::new(),
            queued: BTreeSet::new(),
            spoiled: if resumed { missing.iter().copied().collect() } else { BTreeSet::new() },
            failed_syncs: 0,
            last: None,
            ahead: 0,
            whole: 0,
            finished: false,
        };
        let download = Download {
            content,
            node,
            // For a single part, asking would take as long as fetching it.
            old: if count(content.size) == 1 { Vec::new().into() } else { OnceLock::new() },
            file: file.into(),
            known,
            progress: progress.into(),
            arrived: Condvar::new(),
            reading: RwLock::new(()),
            saving: Mutex::new(()),
        };
        // Some may have arrived shortly before a crash. Nobody knows them any
        // more, so they would only take space. Fetching them reports errors.
        let _ = download.free(&missing);
        let download = Arc::new(download);
        self.downloads.insert(content, download.clone());
        Ok(download)
    }
}

impl Shared {
    /// If the server can't tell them now, everything is fetched.
    fn old_versions<'a>(&self, download: &'a Download) -> &'a [Content] {
        download.old.get_or_init(|| {
            let all = self.remote.versions(download.node).unwrap_or_default().into_iter();
            all.filter(|c| *c != download.content && self.store.has(*c)).take(MAX_OLD).collect()
        })
    }

    /// This part as it was in old versions.
    fn old_parts(&self, download: &Download, part: u64) -> Vec<Vec<u8>> {
        let len = part_len(download.content.size, part);
        self.old_versions(download).iter().filter_map(|old| self.store.read_part(*old, part, len)).collect()
    }

    fn fetch(&self, download: &Download, part: u64, waits: bool) -> io::Result<()> {
        let (content, node) = (download.content, download.node);
        let is_awaited = || waits || download.progress().awaited.contains(&part);
        let get = |old: Vec<Vec<u8>>| {
            let known = old.iter().map(|bytes| leaf(part, bytes)).collect();
            let answer = self.remote.read(ReadRequest { node, content, part, from: 0, len: 0, known }, is_awaited)?;
            let mut found = answer.bytes.map_or(old, |bytes| vec![bytes]).into_iter();
            found
                .find(|bytes| is_part(content, part, bytes, &answer.proof))
                .ok_or("the received content is damaged".into())
        };
        let first = || match part {
            // Opening a file shouldn't take another round trip, and the other parts
            // should know soon.
            0 => thread::scope(|scope| {
                scope.spawn(|| self.old_versions(download));
                get(Vec::new())
            }),
            _ => get(self.old_parts(download, part)),
        };
        // One more attempt, in case it was only damaged on its way.
        let bytes = first().or_else(|_: String| get(Vec::new())).map_err(io::Error::other)?;
        let write = || {
            self.check_space(bytes.len() as u64, LEFT_BY_DOWNLOADS)?;
            download.file.write_all_at(&bytes, part * PART)
        };
        match write() {
            Err(e) if e.kind() == io::ErrorKind::StorageFull && self.make_room(PART) => write()?,
            result => result?,
        }
        self.cache.added(bytes.len() as u64);
        Ok(())
    }

    /// Returns when the part is here, whoever has fetched it. If a program
    /// `waits` for it, it goes before everything that is only read ahead.
    pub fn need(&self, download: &Download, part: u64, waits: bool) -> io::Result<()> {
        let mut progress = download.progress();
        while !progress.parts.has(part) {
            if !progress.loading.insert(part) {
                if waits && progress.awaited.insert(part) {
                    drop(progress);
                    self.remote.hurry();
                    progress = download.progress();
                } else {
                    progress = download.arrived.wait(progress).expect("never held while failing");
                }
                continue;
            }
            let (spoiled, before) = (progress.spoiled.contains(&part), progress.failed_syncs);
            drop(progress);
            let freed = if spoiled { download.free_spoiled(part) } else { Ok(()) };
            let fetched = freed.and_then(|()| self.fetch(download, part, waits));
            progress = download.progress();
            progress.loading.remove(&part);
            progress.awaited.remove(&part);
            // A sync that failed meanwhile may have been about this part.
            if progress.failed_syncs != before {
                progress.spoiled.insert(part);
                drop(progress);
                download.arrived.notify_all();
                fetched?;
                progress = download.progress();
                continue;
            }
            if fetched.is_ok() {
                progress.spoiled.remove(&part);
                progress.parts.add(part);
            }
            let complete = progress.parts.is_complete();
            drop(progress);
            download.arrived.notify_all();
            fetched?;
            return if complete { self.finish(download) } else { Ok(()) };
        }
        Ok(())
    }

    /// Fetches everything that is missing.
    pub fn need_all(&self, download: &Download) -> io::Result<()> {
        let next = AtomicU64::new(0);
        let end = count(download.content.size);
        let work = || -> io::Result<()> {
            loop {
                let part = next.fetch_add(1, Ordering::Relaxed);
                if part >= end {
                    return Ok(());
                }
                // Small files have only one part, and opening them comes first.
                // After a failure the others needn't go on either.
                self.need(download, part, part == 0).inspect_err(|_| next.store(end, Ordering::Relaxed))?;
            }
        };
        download.progress().whole += 1;
        let at_once = end.min(MOST as u64);
        let fetched = thread::scope(|scope| {
            let workers: Vec<_> = (0..at_once).map(|_| scope.spawn(work)).collect();
            workers.into_iter().try_for_each(|w| w.join().expect("fetching has crashed"))
        });
        download.progress().whole -= 1;
        fetched?;
        // It may have been complete already, but not finished due to an error.
        self.finish(download)
    }

    /// Moves a complete download to the cache.
    fn finish(&self, download: &Download) -> io::Result<()> {
        let _one = download.saving.lock().expect("never held while failing");
        download.sync_parts()?;
        if !download.progress().parts.is_complete() {
            return Ok(()); // Some parts could not be saved, so they are fetched again.
        }
        let mut state = self.lock();
        if !state.downloads.get(&download.content).is_some_and(|d| std::ptr::eq(&raw const **d, download)) {
            return Ok(()); // Someone else was faster.
        }
        self.store.finish_download(download.content)?;
        download.progress().finished = true;
        state.downloads.remove(&download.content);
        state.downloaded(download.content);
        Ok(())
    }

    pub fn read(&self, download: &Arc<Download>, offset: u64, size: usize) -> Result<Vec<u8>, Errno> {
        let end = (offset + size as u64).min(download.content.size);
        if offset >= end {
            return Ok(Vec::new());
        }
        let (first, last) = (offset / PART, (end - 1) / PART);
        let most = (self.remote.reads() as u64 * AHEAD).max(FEW_AHEAD);
        // The kernel asks for up to 1 MB. One part after the other would take long.
        let next = download.progress().note_read(first, last, most);
        next.into_iter().for_each(|part| self.ahead.add((download.clone(), part)));
        let _reading = download.hold(first..=last, |part| self.need(download, part, true)).map_err(|e| {
            eprintln!("download failed: {e}");
            errno(e)
        })?;
        let mut bytes = vec![0; (end - offset) as usize];
        download.file.read_exact_at(&mut bytes, offset).map_err(errno)?;
        Ok(bytes)
    }

    pub(crate) fn read_ahead_in_background(self: &Arc<Self>) {
        for _ in 0..MOST {
            let shared = self.clone();
            thread::spawn(move || {
                while !shared.ended.load(Ordering::Relaxed) {
                    let (download, part) = shared.ahead.next();
                    // After a jump, it isn't needed any more.
                    let is_needed = download.progress().queued.remove(&part);
                    if is_needed && let Err(e) = shared.need(&download, part, false) {
                        // Reading the part tries again and reports it.
                        drop(e);
                    }
                }
            });
        }
    }

    /// Remembers which parts have arrived, so a restart can go on from there.
    pub fn save_downloads(&self) {
        let downloads: Vec<_> = self.lock().downloads.values().cloned().collect();
        for download in downloads {
            if let Err(e) = download.save() {
                eprintln!("can't remember downloaded parts: {e}");
            }
        }
        // Whatever nobody uses can be opened again from the disk.
        let unused = |d: &Arc<Download>| Arc::strong_count(d) == 1 && !d.progress().parts.is_unsaved();
        self.lock().downloads.retain(|_, d| !unused(d));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Policy, Remote};
    use std::cell::Cell;
    use std::io::Read;
    use std::net::{TcpListener, TcpStream};
    use std::sync::mpsc::{Receiver, channel};
    use std::time::{Duration, Instant};

    const COUNT: u64 = 40;

    /// The first half is here.
    fn download(test: &str) -> Download {
        let path = std::env::temp_dir().join(format!("holdall-{test}-{}", std::process::id()));
        let file = File::options().read(true).write(true).create(true).truncate(true).open(&path).unwrap();
        file.set_len(COUNT * PART).unwrap();
        fs::remove_file(&path).unwrap();
        let mut parts = Parts::new(COUNT * PART, None);
        for part in 0..COUNT / 2 {
            file.write_all_at(&vec![7; PART as usize], part * PART).unwrap();
            parts.add(part);
        }
        let progress = Progress {
            parts,
            loading: BTreeSet::new(),
            awaited: BTreeSet::new(),
            queued: BTreeSet::new(),
            spoiled: BTreeSet::new(),
            failed_syncs: 0,
            last: Some(15),
            ahead: 0,
            whole: 0,
            finished: false,
        };
        Download {
            content: Content { hash: [0; 32], size: COUNT * PART },
            node: NodeId { device: 1, number: 1 },
            old: Vec::new().into(),
            file: file.into(),
            known: path.with_added_extension("known"),
            progress: progress.into(),
            arrived: Condvar::new(),
            reading: RwLock::new(()),
            saving: Mutex::new(()),
        }
    }

    #[test]
    fn nothing_is_remembered_about_a_finished_download() {
        let download = download("finished");
        download.progress().finished = true;
        download.save().unwrap();
        assert!(!download.known.exists());
    }

    fn first_byte(download: &Download, part: u64) -> u8 {
        let mut byte = [0];
        download.file.read_exact_at(&mut byte, part * PART).unwrap();
        byte[0]
    }

    #[test]
    fn parts_stay_while_someone_reads_them() {
        let download = download("reading");
        thread::scope(|scope| {
            let reading = download.reading.read().unwrap();
            let dropping = scope.spawn(|| download.drop_parts(3 * PART).unwrap());
            while download.has(1) {
                thread::yield_now();
            }
            thread::sleep(Duration::from_millis(100));
            assert_eq!(first_byte(&download, 1), 7, "freed below the reader");
            // Whatever arrived now would be freed as well.
            assert!([1, 2, 3].iter().all(|p| download.progress().loading.contains(p)), "may be fetched too early");
            drop(reading);
            assert_eq!(dropping.join().unwrap(), 3 * PART);
        });
        assert_eq!([0, 1, 3, 4].map(|p| first_byte(&download, p)), [7, 0, 0, 7]);
        assert_eq!([0, 1, 3, 4].map(|p| download.has(p)), [true, false, false, true]);
        assert!(download.progress().loading.is_empty(), "nobody can fetch them again");
        fs::remove_file(&download.known).unwrap();
    }

    #[test]
    fn parts_dropped_just_before_reading_are_fetched_again() {
        let download = download("dropped");
        let dropped = Cell::new(false);
        let need = |part| {
            if !download.has(part) {
                download.file.write_all_at(&vec![8; PART as usize], part * PART)?;
                download.progress().parts.add(part);
            }
            // The cache is cleaned when the last one has just been found.
            if part == 3 && !dropped.replace(true) {
                assert_eq!(download.drop_parts(3 * PART)?, 3 * PART);
            }
            Ok(())
        };
        let reading = download.hold(1..=3, need).unwrap();
        assert_eq!([1, 2, 3].map(|p| first_byte(&download, p)), [8, 8, 8]);
        drop(reading);
        fs::remove_file(&download.known).unwrap();
    }

    /// A client, and the requests it sends. Nobody answers them.
    fn silent_server(test: &str) -> (PathBuf, Arc<Shared>, Receiver<TcpStream>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let folder = std::env::temp_dir().join(format!("holdall-{test}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&folder);
        fs::create_dir(&folder).unwrap();
        let remote = Remote::new(&format!("http://{}", listener.local_addr().unwrap()), "1:abc").unwrap();
        let policy = Policy { max_size: u64::MAX, keep_free: 0 };
        let shared = Shared::open(&folder, remote, policy, Duration::MAX).unwrap();
        let (asked, requests) = channel();
        thread::spawn(move || listener.incoming().try_for_each(|client| asked.send(client.unwrap())));
        (folder, shared.into(), requests)
    }

    /// They all fail now, each after one more attempt.
    fn refuse_all(waiting: Vec<TcpStream>, requests: Receiver<TcpStream>) {
        thread::spawn(move || {
            for mut client in waiting.into_iter().chain(requests) {
                let _ = client.read(&mut [0; 4096]);
                let _ = client.write_all(b"HTTP/1.1 500 No\r\nconnection: close\r\ncontent-length: 0\r\n\r\n");
            }
        });
    }

    #[test]
    fn everything_a_program_reads_is_fetched_and_then_more() {
        let download = download("next");
        let mut progress = download.progress();
        // After a jump, nobody knows what comes next. The first one is fetched by
        // whoever reads it.
        assert_eq!(progress.note_read(20, 23, 8), [21, 22, 23]);
        assert_eq!(progress.note_read(24, 27, 8), [25, 26, 27, 28]);
        assert_eq!(progress.note_read(24, 27, 8), [0; 0], "these are queued");
        assert_eq!(progress.note_read(20, 23, 8), [0; 0], "only late");
        assert_eq!(progress.queued.len(), 7);
        progress.loading.extend([29, 31]);
        progress.parts.add(30);
        assert_eq!(progress.note_read(28, 31, 8), [32, 33]);
        assert_eq!(progress.note_read(36, 39, 8), [37, 38, 39], "a jump");
        assert_eq!(progress.queued, [37, 38, 39].into(), "the others aren't needed any more");
        assert_eq!(progress.note_read(10, 11, 8), [0; 0], "a jump back");
        assert!(progress.queued.is_empty());
        assert_eq!(progress.note_read(2, 3, 8), [0; 0], "these are here");

        // As far ahead as the connection can use.
        (0..COUNT).for_each(|p| progress.parts.remove(p));
        progress.loading.clear();
        assert_eq!(progress.note_read(10, 10, 4), [0; 0]);
        let mut read = |part| progress.note_read(part, part, 4);
        assert_eq!([11, 12, 13, 14].map(|p| read(p).len()), [1, 2, 3, 1]);
        assert_eq!(progress.ahead, 4);
    }

    /// The kernel asks for up to 1 MB. Over a bad connection, one part after the
    /// other would be slow.
    #[test]
    fn a_program_does_not_wait_for_one_part_after_the_other() {
        let (folder, shared, requests) = silent_server("together");
        shared.read_ahead_in_background();
        let download = Arc::new(download("read-together"));
        let mut waiting = Vec::new();
        thread::scope(|scope| {
            let reading = scope.spawn(|| shared.read(&download, 20 * PART, 4 * PART as usize));
            for _ in 0..2 {
                waiting.push(requests.recv_timeout(Duration::from_secs(10)).expect("waits for the first one"));
            }
            // The one the program waits for goes even if two others were faster.
            waiting.extend(requests.recv_timeout(Duration::from_millis(200)));
            // The others wait in the queue, so that they don't hold up other files.
            assert!(requests.recv_timeout(Duration::from_millis(200)).is_err());
            assert!(!reading.is_finished());
            refuse_all(waiting, requests);
            assert!(reading.join().unwrap().is_err());
        });
        fs::remove_dir_all(&folder).unwrap();
    }

    /// Nobody answers, so neither waits for the other.
    #[test]
    fn opening_asks_for_old_versions_and_the_first_part_at_once() {
        let (folder, shared, requests) = silent_server("opening");
        let mut download = download("open-together");
        download.old = OnceLock::new();
        download.progress().parts.remove(0);
        thread::scope(|scope| {
            let opening = scope.spawn(|| shared.need(&download, 0, true));
            let mut waiting: Vec<_> =
                (0..2).map(|_| requests.recv_timeout(Duration::from_secs(10)).expect("both are sent")).collect();
            let mut asked = [*b"POST /...", *b"POST /..."];
            for (client, start) in waiting.iter_mut().zip(&mut asked) {
                client.read_exact(start).unwrap();
            }
            asked.sort_unstable();
            assert_eq!(asked, [*b"POST /rea", *b"POST /ver"]);
            refuse_all(waiting, requests);
            assert!(opening.join().unwrap().is_err());
        });
        fs::remove_dir_all(&folder).unwrap();
    }

    /// One late part stops a program, and then the connection would be idle.
    #[test]
    fn faster_connections_are_read_further_ahead() {
        let (folder, shared, _requests) = silent_server("far");
        let ahead = || {
            let download = Arc::new(download("read-far"));
            (0..COUNT).for_each(|p| download.progress().parts.add(p));
            (0..20).for_each(|p| drop(shared.read(&download, p * PART, 1).unwrap()));
            download.progress().ahead
        };
        assert_eq!(ahead(), FEW_AHEAD);
        // Everything arrives quickly. At first, only the pieces get larger.
        let places: Vec<_> = (0..5).map(|_| shared.remote.line.enter(|| true)).collect();
        for _ in 0..4 + 3 {
            shared.remote.line.measured(Instant::now(), Duration::from_millis(1));
            shared.remote.line.succeeded(Duration::ZERO);
        }
        drop(places);
        assert_eq!((shared.remote.reads(), ahead()), (5, 5 * AHEAD));
        fs::remove_dir_all(&folder).unwrap();
    }

    #[test]
    fn a_part_that_is_queued_goes_at_once_when_a_program_waits_for_it() {
        let (folder, shared, requests) = silent_server("queued");
        let download = download("waited-for");
        download.progress().parts.remove(0);
        thread::scope(|scope| {
            let need = |part, waits| {
                let (shared, download) = (&shared, &download);
                scope.spawn(move || shared.need(download, part, waits).unwrap_err());
            };
            // Nobody gets an answer before the test has seen enough.
            let mut waiting = Vec::new();
            let mut next_is_asked = || {
                let request = requests.recv_timeout(Duration::from_secs(10));
                waiting.push(request.expect("it waits behind others"));
            };
            let nothing_is_asked = || requests.recv_timeout(Duration::from_millis(200)).is_err();
            need(30, false);
            next_is_asked();
            need(31, false);
            next_is_asked();
            need(32, false);
            assert!(nothing_is_asked(), "too much is read ahead");
            need(32, true);
            next_is_asked();
            // Of a file that is needed completely, only the first part goes at
            // once. Small files have no others.
            scope.spawn(|| shared.need_all(&download).unwrap_err());
            next_is_asked();
            assert!(nothing_is_asked(), "a large file holds up others");
            refuse_all(waiting, requests);
        });
        assert!(download.progress().awaited.is_empty());
        fs::remove_dir_all(&folder).unwrap();
    }

    /// Otherwise they would be fetched twice.
    #[test]
    fn what_is_read_next_is_dropped_last() {
        let download = download("unwanted");
        let mut progress = download.progress();
        (0..COUNT).for_each(|p| progress.parts.add(p));
        progress.last = Some(10);
        let far = |from: u64| (1..9).chain((from..COUNT).rev()).collect::<Vec<_>>();
        for (ahead, from) in [(0, 10 + FEW_AHEAD + 1), (20, 31)] {
            progress.ahead = ahead;
            assert_eq!(progress.unwanted(COUNT as usize), far(from));
        }
        assert_eq!(progress.unwanted(2), [1, 2]);
    }

    #[test]
    fn nothing_is_dropped_if_everything_is_needed() {
        let download = download("whole");
        download.progress().whole = 1;
        assert_eq!(download.drop_parts(PART).unwrap(), 0);
        download.progress().whole = 0;
        (0..COUNT).for_each(|p| download.progress().parts.add(p));
        assert_eq!(download.drop_parts(PART).unwrap(), 0);
        assert!((0..COUNT).all(|p| download.has(p)));
    }
}
