//! Storage locations and background copies for Camera Assistant's core services process.
//!
//! A [`Location`] is one place where the server keeps files. Callers name files by a [`RelPath`]
//! and never touch the file system themselves. [`FolderLocation`] keeps the files in a folder.
//!
//! This crate must stay independent of the control API and detection modules.
//! It implements no protocols yet.

mod folder;
mod path;

use std::fmt;
use std::io;
use std::ops::Range;
use std::time::SystemTime;

use bytes::Bytes;
use ca_core::task::BoxFuture;
use futures_util::stream::BoxStream;
use thiserror::Error;

pub use folder::FolderLocation;
pub use path::RelPath;

pub type Result<T> = std::result::Result<T, Error>;

/// The bytes of a range, in order. It ends after the first error.
pub type ByteStream = BoxStream<'static, Result<Bytes>>;

/// The files of a listing, in no particular order. It ends after the first error.
pub type EntryStream = BoxStream<'static, Result<Entry>>;

/// One place where the server can keep files.
///
/// An error of the location itself, such as a root that is gone, is always [`Error::Io`]. It is
/// never reported as an empty listing or a missing file.
pub trait Location: Send + Sync {
    fn id(&self) -> &LocationId;

    fn capabilities(&self) -> Capabilities;

    /// Start writing a file; missing folders on the way to it are created.
    ///
    /// A path has one writer at a time: while it has one, the answer is [`Error::Busy`].
    fn write(
        &self,
        path: &RelPath,
        mode: WriteMode,
    ) -> BoxFuture<'_, Result<Box<dyn LocationWriter>>>;

    /// Read the bytes from `range.start` up to, not including, `range.end`.
    ///
    /// The range must lie within the file as it is now, else the answer is [`Error::Range`]. A
    /// file that is still growing can be read up to its last finished append.
    fn read_range(&self, path: &RelPath, range: Range<u64>) -> BoxFuture<'_, Result<ByteStream>>;

    /// List the files below a folder, at any depth. For the path of a file, list that file.
    ///
    /// Nothing at `prefix` is an empty listing. An unfinished [`WriteMode::Whole`] file is left
    /// out.
    fn list(&self, prefix: &RelPath) -> BoxFuture<'_, Result<EntryStream>>;

    /// Delete a file. A file that is already gone is a success.
    fn delete(&self, path: &RelPath) -> BoxFuture<'_, Result<()>>;

    fn space(&self) -> BoxFuture<'_, Result<Space>>;
}

/// Writes one file on a [`Location`].
///
/// End it with [`finish`](Self::finish) or [`abort`](Self::abort). Dropping it does what
/// a crash does: a growing file stays as far as it was written, and a whole file never appears.
///
/// After an append or sync that failed, or whose future was dropped before it was done, the end
/// of the file is unknown. Every later call except `abort` then fails with [`Error::Writer`].
///
/// An operation whose future is dropped still runs to its end, and the path keeps its writer
/// until then.
pub trait LocationWriter: Send {
    /// Add bytes to the end of the file. A growing file can be read up to here afterwards.
    fn append(&mut self, bytes: Bytes) -> BoxFuture<'_, Result<()>>;

    /// Wait until everything appended so far survives a power cut.
    fn sync(&mut self) -> BoxFuture<'_, Result<()>>;

    /// Sync and close the file. A whole file becomes visible here.
    fn finish(self: Box<Self>) -> BoxFuture<'static, Result<()>>;

    /// Remove what this writer wrote. A file that a whole file would have replaced stays.
    fn abort(self: Box<Self>) -> BoxFuture<'static, Result<()>>;
}

/// How a file comes into being.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteMode {
    /// Readable while it is written. The path must be free, else the answer is
    /// [`Error::Exists`]. Needs [`Capabilities::can_grow`].
    Growing,
    /// Visible only once complete. Replaces a file that is already there.
    Whole,
}

/// What a location can do beyond writing whole files.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Capabilities {
    /// Takes [`WriteMode::Growing`].
    pub can_grow: bool,
    /// Reads a part of a file without reading all of it.
    pub can_read_range: bool,
}

/// The stable id of a location.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct LocationId(String);

impl LocationId {
    pub fn new(id: impl Into<String>) -> Self {
        Self(id.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for LocationId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// A file in a listing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    pub path: RelPath,
    /// In bytes.
    pub size: u64,
    pub modified: SystemTime,
}

/// The space of a location, in bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Space {
    /// What the server can still write, without the part a file system reserves for root.
    pub free: u64,
    pub total: u64,
}

#[derive(Debug, Error)]
pub enum Error {
    #[error("{0:?} is not a valid path on a location")]
    Path(String),
    #[error("{0} does not exist")]
    NotFound(RelPath),
    #[error("{0} already exists")]
    Exists(RelPath),
    #[error("{0} is still being written")]
    Busy(RelPath),
    #[error("bytes {start} to {end} are not within the file's {size} bytes")]
    Range { start: u64, end: u64, size: u64 },
    #[error("the file takes no more writes after an earlier one failed")]
    Writer,
    #[error("storage I/O failed: {0}")]
    Io(#[from] io::Error),
}
