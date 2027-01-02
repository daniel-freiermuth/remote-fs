//! Hash trees of large contents, to prove single parts of them.
//!
//! They only save time: a missing or damaged one is calculated again.

use holdall_core::parts::{Hash, PART, count, is_part, leaf, part_len, proof};
use holdall_core::protocol::{Content, Part, ReadRequest};
use holdall_storage::{create_new, hash_tree};
use std::fs::{self, File};
use std::io::{self, Write};
use std::ops::Range;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, PoisonError};

pub(crate) struct Trees {
    folder: PathBuf,
    /// Calculating takes long, so only one request does it.
    calculating: Mutex<()>,
}

impl Trees {
    pub(crate) fn open(folder: PathBuf) -> io::Result<Self> {
        fs::create_dir_all(&folder)?;
        Ok(Self { folder, calculating: Mutex::new(()) })
    }

    fn path(&self, content: Content) -> PathBuf {
        self.folder.join(format!("{}.{}", blake3::Hash::from_bytes(content.hash).to_hex(), content.size))
    }

    pub(crate) fn write(&self, content: Content, tree: &[Hash]) {
        if !tree.is_empty()
            && let Err(e) = create_new(&self.path(content)).and_then(|mut f| f.write_all(tree.as_flattened()))
        {
            eprintln!("can't save the hashes of {content:?}: {e}");
        }
    }

    fn proof(&self, content: Content, part: u64) -> io::Result<Vec<Hash>> {
        let wanted = proof(part, content.size);
        if wanted.is_empty() {
            return Ok(Vec::new());
        }
        let file = File::open(self.path(content))?;
        let read = |at: &u64| {
            let mut hash = Hash::default();
            file.read_exact_at(&mut hash, at * size_of::<Hash>() as u64).map(|()| hash)
        };
        wanted.iter().map(read).collect()
    }

    fn calculate(&self, file: &File, content: Content) -> io::Result<Vec<Hash>> {
        let (found, tree) = hash_tree(file)?;
        if found != content {
            return Err(io::Error::other(format!("stored content {content:?} is damaged")));
        }
        self.write(content, &tree);
        Ok(tree)
    }

    /// The hashes of these parts, without those that don't exist. Damaged hashes
    /// may be wrong.
    pub(crate) fn leaves(&self, file: &File, content: Content, parts: Range<u64>) -> io::Result<Vec<Hash>> {
        let all = count(content.size);
        let (first, end) = (parts.start.min(all), parts.end.min(all));
        let mut hashes = vec![Hash::default(); (end - first) as usize];
        let read = File::open(self.path(content))
            .and_then(|tree| tree.read_exact_at(hashes.as_flattened_mut(), first * size_of::<Hash>() as u64));
        if read.is_ok() {
            return Ok(hashes);
        }
        let _one = self.calculating.lock().unwrap_or_else(PoisonError::into_inner);
        let tree = self.calculate(file, content)?;
        Ok(tree.into_iter().take(end as usize).skip(first as usize).collect())
    }

    /// Reads a part, which must exist, for someone who may know it already.
    pub(crate) fn read_part(&self, file: &Path, request: &ReadRequest) -> io::Result<Part> {
        let (mut proof, mut bytes) = self.proven(file, request.content, request.part)?;
        let is_known = request.known.contains(&leaf(request.part, &bytes));
        let from = (request.from as usize).min(bytes.len());
        if from > 0 {
            bytes.drain(..from);
            proof.clear();
        }
        bytes.truncate(request.len as usize);
        Ok(Part { proof, bytes: (!is_known).then_some(bytes) })
    }

    /// A part with its proof. Never returns damaged data.
    fn proven(&self, file: &Path, content: Content, part: u64) -> io::Result<(Vec<Hash>, Vec<u8>)> {
        let file = File::open(file)?;
        let mut bytes = vec![0; part_len(content.size, part) as usize];
        file.read_exact_at(&mut bytes, part * PART)?;
        let proven = || self.proof(content, part).ok().filter(|p| is_part(content, part, &bytes, p));
        if let Some(proof) = proven() {
            return Ok((proof, bytes));
        }
        let _one = self.calculating.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(proof) = proven() {
            return Ok((proof, bytes));
        }
        let tree = self.calculate(&file, content)?;
        // Not read back, since there may be no space for saving it.
        let hashes = proof(part, content.size).into_iter().map(|at| tree.get(at as usize).copied());
        let proof = hashes.collect::<Option<Vec<Hash>>>().filter(|p| is_part(content, part, &bytes, p));
        let proof = proof.ok_or_else(|| io::Error::other(format!("{content:?} can't be proven")))?;
        Ok((proof, bytes))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::MetadataExt;
    use std::time::Duration;

    #[test]
    fn hashes_that_cannot_be_saved_are_still_used() {
        let folder = std::env::temp_dir().join(format!("holdall-trees-{}", std::process::id()));
        let _ = fs::remove_dir_all(&folder);
        let trees = Trees::open(folder.join("trees")).unwrap();
        let bytes: Vec<u8> = (0..PART * 2 + 7).map(|n| (n % 251) as u8).collect();
        let (file, content) = (folder.join("file"), Content::of(&bytes));
        fs::write(&file, &bytes).unwrap();
        fs::remove_dir(folder.join("trees")).unwrap();
        for part in 0..3 {
            let (proof, bytes) = trees.proven(&file, content, part).unwrap();
            assert!(is_part(content, part, &bytes, &proof), "part {part}");
        }
        let read = |from, len, known| {
            let node = holdall_core::protocol::ROOT;
            trees.read_part(&file, &ReadRequest { node, content, part: 1, from, len, known }).unwrap()
        };
        let part = &bytes[PART as usize..][..PART as usize];
        let (first, next) = (read(0, 100, Vec::new()), read(100, 50, vec![[1; 32]]));
        assert!(is_part(content, 1, part, &first.proof) && next.proof.is_empty(), "one proof is enough");
        assert_eq!([first, next].map(|p| p.bytes.unwrap()), [&part[..100], &part[100..150]]);
        assert_eq!(read(u32::MAX, u32::MAX, Vec::new()).bytes.unwrap(), [0u8; 0]);
        assert!(read(0, 100, vec![[1; 32], leaf(1, part)]).bytes.is_none());
        let damaged = [&bytes[1..], &[0]].concat();
        fs::write(&file, damaged).unwrap();
        assert!(trees.proven(&file, content, 0).is_err());
        fs::remove_dir_all(&folder).unwrap();
    }

    /// Reading a large file takes long, and many parts are asked for at once.
    #[test]
    fn hashes_are_calculated_only_once() {
        let folder = std::env::temp_dir().join(format!("holdall-trees-once-{}", std::process::id()));
        let _ = fs::remove_dir_all(&folder);
        let trees = Trees::open(folder.join("trees")).unwrap();
        let bytes = vec![5; PART as usize * 3];
        let (file, content) = (folder.join("file"), Content::of(&bytes));
        fs::write(&file, &bytes).unwrap();
        let number = || fs::metadata(trees.path(content)).unwrap().ino();
        std::thread::scope(|scope| {
            let calculating = trees.calculating.lock().unwrap();
            let waiting = scope.spawn(|| trees.proven(&file, content, 1).unwrap());
            std::thread::sleep(Duration::from_millis(200));
            assert!(!waiting.is_finished());
            trees.calculate(&File::open(&file).unwrap(), content).unwrap();
            let first = number();
            drop(calculating);
            let (proof, bytes) = waiting.join().unwrap();
            assert!(is_part(content, 1, &bytes, &proof));
            assert_eq!(number(), first, "calculated again");
        });
        fs::remove_dir_all(&folder).unwrap();
    }
}
