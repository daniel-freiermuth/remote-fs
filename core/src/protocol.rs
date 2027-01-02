//! Identifiers and messages shared by client and server.

use crate::parts::Hash;
use serde::de::Error;
use serde::{Deserialize, Deserializer, Serialize};
use std::fmt;
use std::time::Duration;

/// Client and server only talk if this is the same on both sides. Increase it
/// with every change to the messages; `server/tests/protocol.rs` notices them.
pub const PROTOCOL: u32 = 9;
/// The HTTP header that carries it, in every request and every answer.
pub const PROTOCOL_HEADER: &str = "holdall-protocol";

/// Position in the server's order of changes.
pub type Seq = u64;

/// Parts compared at once, see [`Request::Compare`]. With 256 MB, neither side is
/// busy for long.
pub const MAX_COMPARED: u64 = 1_000;

/// The base of content that a server restored from a backup may lack: if it was
/// already a version of the file, nothing is changed. Otherwise both are kept.
pub const RECOVERED: Seq = Seq::MAX;

/// Identifies one database, chosen at random when it is created.
pub type Id = [u8; 16];

/// Position in the history of one particular server.
///
/// A server restored from a backup goes on with the same numbers for other
/// changes. Each start of the server gets a random ID, which tells them apart.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Position {
    /// The start during which the server got there.
    pub run: u32,
    pub run_id: Id,
    pub seq: Seq,
}

/// Unchangeable file content, identified by its BLAKE3 checksum.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Content {
    pub hash: [u8; 32],
    pub size: u64,
}

impl Content {
    pub fn of(bytes: &[u8]) -> Self {
        Self { hash: *blake3::hash(bytes).as_bytes(), size: bytes.len() as u64 }
    }
}

impl fmt::Debug for Content {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "#{:02x}{:02x}{:02x}", self.hash[0], self.hash[1], self.hash[2])
    }
}

/// What programs expect to be kept besides the content. Differences here are
/// never a conflict.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Attributes {
    /// Nanoseconds since 1970.
    pub modified: i64,
    pub executable: bool,
}

/// Permanent identity of a file or folder. The creating device picks it, so
/// files can be created without a connection. Device 0 is the server.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct NodeId {
    pub device: u32,
    pub number: u32,
}

pub const ROOT: NodeId = NodeId { device: 0, number: 0 };

/// Lets the server recognise a repeated change.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ChangeId {
    pub device: u32,
    pub number: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Kind {
    Folder,
    File,
}

/// A file or folder as the server knows it.
///
/// Content and place have separate versions, so renaming a file on one device
/// does not conflict with editing it on another.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Node {
    pub id: NodeId,
    pub parent: NodeId,
    pub name: String,
    pub kind: Kind,
    pub content: Option<Content>,
    pub attributes: Attributes,
    pub deleted: bool,
    pub content_version: Seq,
    pub place_version: Seq,
    /// Last change of any sort.
    pub seq: Seq,
}

/// In bytes.
pub const MAX_NAME: usize = 255;

/// Devices show names as they are, so a name must not be able to point anywhere
/// else.
pub fn is_valid_name(name: &str) -> bool {
    !matches!(name, "" | "." | "..") && name.len() <= MAX_NAME && !name.contains(['/', '\0'])
}

impl Node {
    /// Whoever receives one that isn't must not use it. Otherwise everything else
    /// would have to expect e.g. folders with content.
    pub(crate) fn is_possible(&self) -> bool {
        self.id != ROOT
            && is_valid_name(&self.name)
            && (self.kind == Kind::File) == self.content.is_some()
            && self.content_version.max(self.place_version) <= self.seq
    }
}

fn possible<'de, D: Deserializer<'de>>(from: D) -> Result<Node, D::Error> {
    let node = Node::deserialize(from)?;
    if node.is_possible() { Ok(node) } else { Err(D::Error::custom("there can't be such a file or folder")) }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Change {
    pub id: ChangeId,
    pub node: NodeId,
    pub action: Action,
}

/// Every action names the version it is based on.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Action {
    Create {
        parent: NodeId,
        name: String,
        kind: Kind,
        content: Option<Content>,
        attributes: Attributes,
    },
    SetContent {
        base: Seq,
        content: Content,
        attributes: Attributes,
    },
    /// Has no effect if the content has changed since `base`.
    SetAttributes {
        base: Seq,
        attributes: Attributes,
    },
    Move {
        base: Seq,
        parent: NodeId,
        name: String,
    },
    Delete {
        base: Seq,
    },
}

impl Action {
    pub fn content(&self) -> Option<Content> {
        match self {
            Action::Create { content, .. } => *content,
            Action::SetContent { content, .. } => Some(*content),
            Action::SetAttributes { .. } | Action::Move { .. } | Action::Delete { .. } => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Outcome {
    /// The change was handled; this is the node now. The server may have chosen
    /// another name, or kept a place or file that someone else changed first.
    Done(#[serde(deserialize_with = "possible")] Node),
    /// The same folder or an identical file already existed under this name.
    Merged(#[serde(deserialize_with = "possible")] Node),
    /// Someone else changed the content first. Both versions are stored.
    Conflict {
        #[serde(deserialize_with = "possible")]
        original: Node,
        #[serde(deserialize_with = "possible")]
        copy: Node,
    },
    /// Not applied; may be sent again unchanged.
    Refused(Refusal),
    /// Not applied: the content has not arrived completely.
    NeedContent,
}

/// Why a change needs the user's attention.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Refusal {
    NoAccess,
    UnknownNode,
    InvalidName,
    /// Found by the client itself: its pending content can't be read.
    Unreadable,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Request {
    /// Changes after `since`.
    Feed {
        since: Seq,
    },
    /// What is in this folder, from the name after `after` on. Lets a client
    /// show a folder before it knows the complete list.
    Folder {
        folder: NodeId,
        after: String,
    },
    /// What has this name. Much faster than a very large folder.
    Name {
        folder: NodeId,
        name: String,
    },
    /// Which parts of this content are missing?
    Offer {
        content: Content,
    },
    /// A part, or a piece of it. Pieces come in order, and a part only counts once
    /// it is complete.
    Part {
        content: Content,
        offset: u64,
        bytes: Vec<u8>,
    },
    Commit {
        changes: Vec<Change>,
    },
    /// This content is similar to what `node` has on the server. These are the
    /// hashes of its parts from number `first` on, see [`crate::parts::leaf`].
    /// The server takes over those that it has at the same place.
    Compare {
        content: Content,
        node: NodeId,
        first: u64,
        hashes: Vec<Hash>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Response {
    /// Every node changed in `since..=upto`, in its latest state.
    Feed {
        since: Seq,
        upto: Seq,
        /// There is nothing after `upto`.
        complete: bool,
        #[serde(with = "crate::columns")]
        nodes: Vec<Node>,
    },
    /// The first answer also contains the folder itself.
    Folder {
        folder: NodeId,
        after: String,
        /// There are no names after those in `nodes`.
        complete: bool,
        #[serde(with = "crate::columns")]
        nodes: Vec<Node>,
    },
    /// Also contains the folder itself.
    Name {
        folder: NodeId,
        name: String,
        #[serde(with = "crate::columns")]
        nodes: Vec<Node>,
    },
    /// Offsets of missing parts, possibly not all of them; empty means the
    /// content is complete.
    Missing {
        content: Content,
        offsets: Vec<u64>,
        /// Comparing goes on with this part. After the last one, it is over.
        compared: u64,
    },
    /// This device may not upload.
    Denied {
        content: Content,
    },
    Results(Vec<(ChangeId, Outcome)>),
}

/// What travels to the server: requests, and enough about the client to notice
/// that one side was reset or restored from a backup.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Envelope {
    pub installation: Id,
    /// The server this client has worked with so far.
    pub server: Option<Id>,
    /// The last position this client has heard of.
    pub reached: Option<Position>,
    pub next_change: u64,
    pub requests: Vec<Request>,
}

/// Compressed with zstd on its way.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Reply {
    Ok {
        server: Id,
        position: Position,
        responses: Vec<Response>,
    },
    /// Nothing was done. Going on could lose data.
    Halt(Halt),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Halt {
    /// This device already belongs to another data folder.
    OtherInstallation,
    OtherServer,
    /// The server was restored from a backup. With all its starts, so that the
    /// client can find out what both still have in common.
    ServerIsOlder(Vec<Position>),
    /// The client's data folder was restored from a backup.
    ClientIsOlder,
}

/// Asks for the number of the last change, but only once it is not `known` any
/// more. After [`LONGEST_WAIT`] the answer comes anyway.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct WaitRequest {
    pub known: Seq,
}

pub const LONGEST_WAIT: Duration = Duration::from_secs(60);

/// Asks for one part of a file's content. A checksum alone gives no access.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReadRequest {
    pub node: NodeId,
    pub content: Content,
    pub part: u64,
    /// Only this piece of the part, for slow connections.
    pub from: u32,
    pub len: u32,
    /// Hashes of this part in other versions that are here, see [`crate::parts::leaf`].
    pub known: Vec<Hash>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Part {
    /// Of the whole part, see [`crate::parts`]. Only comes with its beginning.
    pub proof: Vec<Hash>,
    /// `None` if the one who asks knows them already.
    pub bytes: Option<Vec<u8>>,
}

/// Asks for the contents that a file has or once had, the newest first and at most
/// [`MAX_VERSIONS`]. The answer is a list of [`Content`].
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct VersionsRequest {
    pub node: NodeId,
}

/// These take 40 KB, much less than the first part of a file.
pub const MAX_VERSIONS: usize = 1_000;
