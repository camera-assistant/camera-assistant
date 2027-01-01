//! The location in the file system that the server is given.

use std::collections::HashSet;
use std::fs::{self, File, OpenOptions};
use std::io::{self, ErrorKind, Write as _};
use std::ops::Range;
use std::os::unix::fs::FileExt as _;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};

use bytes::Bytes;
use ca_core::task::{BoxFuture, spawn_blocking_named};
use futures_util::{StreamExt as _, TryStreamExt as _, stream};

use crate::{
    ByteStream, Capabilities, Entry, EntryStream, Error, Location, LocationId, LocationWriter,
    RelPath, Result, Space, WriteMode,
};

/// The most bytes that one item of a [`ByteStream`] holds.
const CHUNK: u64 = 256 * 1024;

/// A location in a folder: a volume, a mounted drive or share, or any other folder.
///
/// The root must exist and is never created, because a root that is gone may be a drive that is
/// not mounted. Folders below it are created when a file needs them and removed with their last
/// file.
pub struct FolderLocation {
    id: LocationId,
    root: Arc<Root>,
}

impl FolderLocation {
    /// Does not touch the disk, so a root that is missing shows at the first use.
    pub fn new(id: LocationId, root: impl Into<PathBuf>) -> Self {
        Self {
            id,
            root: Arc::new(Root {
                path: root.into(),
                folders: Mutex::new(()),
                writing: Mutex::new(HashSet::new()),
            }),
        }
    }
}

impl Location for FolderLocation {
    fn id(&self) -> &LocationId {
        &self.id
    }

    fn capabilities(&self) -> Capabilities {
        Capabilities {
            can_grow: true,
            can_read_range: true,
        }
    }

    fn write(
        &self,
        path: &RelPath,
        mode: WriteMode,
    ) -> BoxFuture<'_, Result<Box<dyn LocationWriter>>> {
        let (root, path) = (Arc::clone(&self.root), path.clone());
        Box::pin(blocking("storage.create", move || {
            let writer: Box<dyn LocationWriter> =
                Box::new(FolderWriter::create(root, &path, mode)?);
            Ok(writer)
        }))
    }

    fn read_range(&self, path: &RelPath, range: Range<u64>) -> BoxFuture<'_, Result<ByteStream>> {
        let (root, path) = (Arc::clone(&self.root), path.clone());
        Box::pin(async move {
            let (start, end) = (range.start, range.end);
            let file = blocking("storage.open", move || root.open(&path, range)).await?;
            let chunks = stream::try_unfold((file, start), move |(file, start)| async move {
                if start == end {
                    return Ok(None);
                }
                blocking("storage.read", move || {
                    let length = CHUNK.min(end - start);
                    let mut chunk = vec![0; length as usize];
                    file.read_exact_at(&mut chunk, start)?;
                    Ok(Some((Bytes::from(chunk), (file, start + length))))
                })
                .await
            });
            Ok(chunks.boxed())
        })
    }

    fn list(&self, prefix: &RelPath) -> BoxFuture<'_, Result<EntryStream>> {
        let (root, prefix) = (Arc::clone(&self.root), prefix.clone());
        Box::pin(async move {
            let walk = Arc::clone(&root);
            let (files, folders) =
                blocking("storage.list", move || root.list_prefix(prefix)).await?;
            // One folder per step, so a long listing holds one folder's files in memory.
            let below = stream::try_unfold(folders, move |mut folders| {
                let root = Arc::clone(&walk);
                async move {
                    let Some(folder) = folders.pop() else {
                        return Ok(None);
                    };
                    blocking("storage.list", move || {
                        let (files, found) = root.list_folder(&folder)?;
                        folders.extend(found);
                        Ok(Some((files, folders)))
                    })
                    .await
                }
            });
            Ok(stream::once(async { Ok(files) })
                .chain(below)
                .map_ok(|files| stream::iter(files.into_iter().map(Ok)))
                .try_flatten()
                .boxed())
        })
    }

    fn delete(&self, path: &RelPath) -> BoxFuture<'_, Result<()>> {
        let (root, path) = (Arc::clone(&self.root), self.root.resolve(path));
        Box::pin(blocking("storage.delete", move || root.remove(&path)))
    }

    fn space(&self) -> BoxFuture<'_, Result<Space>> {
        let root = Arc::clone(&self.root);
        Box::pin(blocking("storage.space", move || {
            let stat = rustix::fs::statvfs(&root.path).map_err(io::Error::from)?;
            Ok(Space {
                free: stat.f_bavail * stat.f_frsize,
                total: stat.f_blocks * stat.f_frsize,
            })
        }))
    }
}

struct FolderWriter {
    /// Shared with every operation that runs, so the file stays this writer's until the last
    /// of them has ended.
    claim: Arc<Claim>,
    /// Where the bytes go.
    path: PathBuf,
    /// The name that a whole file gets once it is complete.
    rename_to: Option<PathBuf>,
    /// Absent while an operation runs, and after one that failed or was dropped.
    file: Option<File>,
}

impl FolderWriter {
    fn create(root: Arc<Root>, path: &RelPath, mode: WriteMode) -> Result<Self> {
        let target = root.resolve(path);
        let claim = Claim::take(root, &target).ok_or_else(|| Error::Busy(path.clone()))?;
        let (written, rename_to) = match mode {
            WriteMode::Growing => (target, None),
            // The fixed name lets the next write of this file clear what a crash left behind.
            WriteMode::Whole => (partial(&target), Some(target)),
        };
        let file = claim
            .root
            .create(&written, rename_to.is_some())
            .map_err(|error| match error.kind() {
                ErrorKind::AlreadyExists => Error::Exists(path.clone()),
                _ => error.into(),
            })?;
        if rename_to.is_none() {
            // A growing file is there from now on, so a power cut must not take its name.
            sync_parent(&written)?;
        }
        Ok(Self {
            claim: Arc::new(claim),
            path: written,
            rename_to,
            file: Some(file),
        })
    }

    /// Run one operation on the file, and keep the file only if it succeeds.
    async fn with_file(
        &mut self,
        name: &'static str,
        operation: impl FnOnce(&File) -> io::Result<()> + Send + 'static,
    ) -> Result<()> {
        let file = self.file.take().ok_or(Error::Writer)?;
        let claim = Arc::clone(&self.claim);
        let file = blocking(name, move || {
            // Held to the end of the operation, also when nobody waits for it any more.
            let _claim = claim;
            operation(&file)?;
            Ok(file)
        })
        .await?;
        self.file = Some(file);
        Ok(())
    }
}

impl LocationWriter for FolderWriter {
    fn append(&mut self, bytes: Bytes) -> BoxFuture<'_, Result<()>> {
        Box::pin(self.with_file("storage.append", move |mut file| file.write_all(&bytes)))
    }

    fn sync(&mut self) -> BoxFuture<'_, Result<()>> {
        Box::pin(self.with_file("storage.sync", File::sync_data))
    }

    fn finish(self: Box<Self>) -> BoxFuture<'static, Result<()>> {
        Box::pin(blocking("storage.finish", move || {
            let result = match &self.file {
                Some(file) => close(file, &self.path, self.rename_to.as_deref()),
                None => Err(Error::Writer),
            };
            if result.is_err() && self.rename_to.is_some() {
                // The first error is the one to report.
                let _ = self.claim.root.remove(&self.path);
            }
            result
        }))
    }

    fn abort(self: Box<Self>) -> BoxFuture<'static, Result<()>> {
        Box::pin(blocking("storage.abort", move || {
            self.claim.root.remove(&self.path)
        }))
    }
}

/// A file's place in [`Root::writing`], given back when it is dropped.
struct Claim {
    root: Arc<Root>,
    target: PathBuf,
}

impl Claim {
    /// Nothing while the file has a writer.
    fn take(root: Arc<Root>, target: &Path) -> Option<Self> {
        let free = root
            .writing
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(target.to_owned());
        free.then(|| Self {
            root,
            target: target.to_owned(),
        })
    }
}

impl Drop for Claim {
    fn drop(&mut self) {
        self.root
            .writing
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&self.target);
    }
}

/// The blocking file operations of a location.
struct Root {
    path: PathBuf,
    /// Held while folders are created or removed, so that a new file never loses its folder
    /// between the two.
    folders: Mutex<()>,
    /// The files that have a writer.
    writing: Mutex<HashSet<PathBuf>>,
}

impl Root {
    fn resolve(&self, path: &RelPath) -> PathBuf {
        self.path.join(path.as_str())
    }

    /// Call when something below the root is not there: an error if the root is gone too.
    fn check(&self) -> Result<()> {
        self.path.metadata()?;
        Ok(())
    }

    /// Create a new file and the folders on the way to it. With `replace`, a file that is there
    /// goes first; without it, that file is an error.
    fn create(&self, path: &Path, replace: bool) -> io::Result<File> {
        let _folders = self.folders.lock().unwrap_or_else(PoisonError::into_inner);
        // Not `create_dir_all`, which would create the root as well.
        let mut missing: Vec<_> = self.parents(path).collect();
        while let Some(folder) = missing.pop() {
            match fs::create_dir(folder) {
                Ok(()) => sync_parent(folder)?,
                Err(error) if error.kind() != ErrorKind::AlreadyExists => return Err(error),
                Err(_) => {}
            }
        }
        if replace {
            match fs::remove_file(path) {
                Err(error) if error.kind() != ErrorKind::NotFound => return Err(error),
                _ => {}
            }
        }
        OpenOptions::new().write(true).create_new(true).open(path)
    }

    fn open(&self, path: &RelPath, range: Range<u64>) -> Result<File> {
        let file = match File::open(self.resolve(path)) {
            Err(error) if error.kind() == ErrorKind::NotFound => {
                self.check()?;
                return Err(Error::NotFound(path.clone()));
            }
            file => file?,
        };
        let size = file.metadata()?.len();
        if range.start > range.end || range.end > size {
            return Err(Error::Range {
                start: range.start,
                end: range.end,
                size,
            });
        }
        Ok(file)
    }

    /// The file or the folder at `prefix`, as the files found and the folders still to list.
    fn list_prefix(&self, prefix: RelPath) -> Result<(Vec<Entry>, Vec<RelPath>)> {
        match self.resolve(&prefix).metadata() {
            Ok(meta) if meta.is_dir() => Ok((Vec::new(), vec![prefix])),
            Ok(meta) => Ok((vec![entry(prefix, &meta)?], Vec::new())),
            Err(error) if error.kind() == ErrorKind::NotFound => {
                self.check()?;
                Ok((Vec::new(), Vec::new()))
            }
            Err(error) => Err(error.into()),
        }
    }

    /// The files and the folders directly in `folder`. What disappears meanwhile is left out.
    fn list_folder(&self, folder: &RelPath) -> Result<(Vec<Entry>, Vec<RelPath>)> {
        let (mut files, mut folders) = (Vec::new(), Vec::new());
        let found = match fs::read_dir(self.resolve(folder)) {
            Err(error) if error.kind() == ErrorKind::NotFound => {
                self.check()?;
                return Ok((files, folders));
            }
            found => found?,
        };
        for item in found {
            let item = item?;
            // A name that is no valid path is not a file that a caller wrote here.
            let Some(path) = item
                .file_name()
                .to_str()
                .and_then(|name| RelPath::new(format!("{folder}/{name}")).ok())
            else {
                continue;
            };
            // Through a link, as every other operation goes: a folder may live on another disk.
            let meta = match fs::metadata(item.path()) {
                Err(error) if error.kind() == ErrorKind::NotFound => continue,
                meta => meta?,
            };
            if meta.is_dir() {
                folders.push(path);
            } else if meta.is_file() {
                files.push(entry(path, &meta)?);
            }
        }
        Ok((files, folders))
    }

    /// Remove a file and the folders that it leaves empty.
    fn remove(&self, path: &Path) -> Result<()> {
        match fs::remove_file(path) {
            Err(error) if error.kind() == ErrorKind::NotFound => return self.check(),
            removed => removed?,
        }
        let _folders = self.folders.lock().unwrap_or_else(PoisonError::into_inner);
        for folder in self.parents(path) {
            // Fails on the first folder that still holds something.
            if fs::remove_dir(folder).is_err() {
                break;
            }
        }
        Ok(())
    }

    /// The folders between a file and the root, deepest first.
    fn parents<'a>(&'a self, path: &'a Path) -> impl Iterator<Item = &'a Path> {
        path.ancestors()
            .skip(1)
            .take_while(|folder| *folder != self.path)
    }
}

/// The name of a whole file until it is complete. No [`RelPath`] can name it.
fn partial(target: &Path) -> PathBuf {
    let name = target.file_name().unwrap_or_default().to_string_lossy();
    target.with_file_name(format!(".{name}.partial"))
}

fn entry(path: RelPath, meta: &fs::Metadata) -> Result<Entry> {
    Ok(Entry {
        path,
        size: meta.len(),
        modified: meta.modified()?,
    })
}

fn close(file: &File, path: &Path, rename_to: Option<&Path>) -> Result<()> {
    file.sync_all()?;
    if let Some(target) = rename_to {
        fs::rename(path, target)?;
        sync_parent(target)?;
    }
    Ok(())
}

/// A name is kept in its folder, which has to reach the disk as well before the name survives a
/// power cut.
fn sync_parent(path: &Path) -> io::Result<()> {
    match path.parent() {
        Some(folder) => File::open(folder)?.sync_all(),
        None => Ok(()),
    }
}

async fn blocking<T: Send + 'static>(
    name: &'static str,
    operation: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    spawn_blocking_named(name, operation)
        .await
        .map_err(io::Error::other)?
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Folder(PathBuf);

    impl Folder {
        fn new(name: &str) -> Self {
            let path =
                std::env::temp_dir().join(format!("ca-storage-{name}-{}", std::process::id()));
            fs::create_dir(&path).unwrap();
            Self(path)
        }

        fn location(&self) -> Box<dyn Location> {
            Box::new(FolderLocation::new(LocationId::new("disk"), &self.0))
        }
    }

    impl Drop for Folder {
        fn drop(&mut self) {
            fs::remove_dir_all(&self.0).unwrap();
        }
    }

    fn path(path: &str) -> RelPath {
        RelPath::new(path).unwrap()
    }

    async fn put(location: &dyn Location, name: &str, bytes: &'static [u8]) {
        let mut writer = location.write(&path(name), WriteMode::Whole).await.unwrap();
        writer.append(Bytes::from_static(bytes)).await.unwrap();
        writer.finish().await.unwrap();
    }

    async fn read(location: &dyn Location, name: &str, range: Range<u64>) -> Result<Vec<u8>> {
        let chunks: Vec<Bytes> = location
            .read_range(&path(name), range)
            .await?
            .try_collect()
            .await?;
        Ok(chunks.concat())
    }

    async fn list(location: &dyn Location, prefix: &str) -> Result<Vec<(String, u64)>> {
        let entries: Vec<Entry> = location.list(&path(prefix)).await?.try_collect().await?;
        let mut files: Vec<_> = entries
            .into_iter()
            .map(|entry| (entry.path.to_string(), entry.size))
            .collect();
        files.sort();
        Ok(files)
    }

    /// Poll `operation` once, which starts its blocking part, and find it unfinished.
    async fn start(operation: &mut BoxFuture<'_, Result<()>>) {
        std::future::poll_fn(|context| {
            assert!(operation.as_mut().poll(context).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
    }

    /// A writer for `name`, once the operation that still holds the file has ended.
    async fn write_when_free(location: &FolderLocation, name: &RelPath) -> Box<dyn LocationWriter> {
        loop {
            match location.write(name, WriteMode::Whole).await {
                Err(Error::Busy(_)) => tokio::task::yield_now().await,
                writer => return writer.unwrap(),
            }
        }
    }

    #[tokio::test]
    async fn a_growing_file_is_readable_after_each_append() {
        let folder = Folder::new("growing");
        let location = folder.location();
        let name = "recordings/cam/1.video.mp4";
        let mut writer = location
            .write(&path(name), WriteMode::Growing)
            .await
            .unwrap();
        writer.append(Bytes::from_static(b"init")).await.unwrap();
        assert_eq!(read(&*location, name, 0..4).await.unwrap(), b"init");
        writer.append(Bytes::from_static(b"frag")).await.unwrap();
        writer.sync().await.unwrap();
        assert_eq!(read(&*location, name, 2..8).await.unwrap(), b"itfrag");
        assert_eq!(
            list(&*location, "recordings").await.unwrap(),
            [(name.to_owned(), 8)]
        );
        writer.finish().await.unwrap();
        assert_eq!(read(&*location, name, 0..8).await.unwrap(), b"initfrag");
    }

    #[tokio::test]
    async fn a_growing_file_never_overwrites_one_that_exists() {
        let folder = Folder::new("exists");
        let location = folder.location();
        put(&*location, "a/file", b"footage").await;
        let refused = location.write(&path("a/file"), WriteMode::Growing).await;
        assert!(matches!(refused, Err(Error::Exists(name)) if name == path("a/file")));
        assert_eq!(read(&*location, "a/file", 0..7).await.unwrap(), b"footage");
    }

    #[tokio::test]
    async fn a_whole_file_replaces_the_old_one_only_when_finished() {
        let folder = Folder::new("whole");
        let location = folder.location();
        put(&*location, "events/1.json", b"old").await;
        let mut writer = location
            .write(&path("events/1.json"), WriteMode::Whole)
            .await
            .unwrap();
        writer.append(Bytes::from_static(b"newer")).await.unwrap();
        let old = [("events/1.json".to_owned(), 3)];
        assert_eq!(list(&*location, "events").await.unwrap(), old);
        assert_eq!(
            read(&*location, "events/1.json", 0..3).await.unwrap(),
            b"old"
        );
        writer.finish().await.unwrap();
        assert_eq!(
            read(&*location, "events/1.json", 0..5).await.unwrap(),
            b"newer"
        );
        assert_eq!(fs::read_dir(folder.0.join("events")).unwrap().count(), 1);
    }

    #[tokio::test]
    async fn a_whole_file_starts_over_what_a_dropped_writer_left() {
        let folder = Folder::new("leftover");
        let location = folder.location();
        let mut writer = location
            .write(&path("copy"), WriteMode::Whole)
            .await
            .unwrap();
        writer
            .append(Bytes::from_static(b"longer than"))
            .await
            .unwrap();
        drop(writer);
        assert_eq!(list(&*location, "copy").await.unwrap(), []);
        put(&*location, "copy", b"this").await;
        assert_eq!(
            list(&*location, "copy").await.unwrap(),
            [("copy".to_owned(), 4)]
        );
        assert_eq!(fs::read_dir(&folder.0).unwrap().count(), 1);
    }

    #[tokio::test]
    async fn a_file_has_one_writer_until_that_one_is_done() {
        let folder = Folder::new("busy");
        let location = folder.location();
        let name = path("a/file");
        for mode in [WriteMode::Whole, WriteMode::Growing] {
            let writer = location.write(&name, mode).await.unwrap();
            let refused = location.write(&name, WriteMode::Whole).await;
            assert!(matches!(refused, Err(Error::Busy(busy)) if busy == name));
            writer.abort().await.unwrap();
        }
        drop(location.write(&name, WriteMode::Whole).await.unwrap());
        put(&*location, "a/file", b"done").await;
        put(&*location, "a/file", b"again").await;
        assert_eq!(read(&*location, "a/file", 0..5).await.unwrap(), b"again");
    }

    #[tokio::test]
    async fn a_dropped_operation_keeps_the_file_until_it_ends() {
        let folder = Folder::new("dropped");
        let location = FolderLocation::new(LocationId::new("disk"), &folder.0);
        let name = path("a/file");
        let mut writer =
            FolderWriter::create(Arc::clone(&location.root), &name, WriteMode::Growing).unwrap();
        let (resume, paused) = std::sync::mpsc::channel::<()>();
        let mut operation: BoxFuture<'_, Result<()>> =
            Box::pin(writer.with_file("storage.test", move |_| {
                // Returns when `resume` is dropped.
                let _ = paused.recv();
                Ok(())
            }));
        start(&mut operation).await;
        drop(operation);
        let more = Bytes::from_static(b"more");
        assert!(matches!(writer.append(more).await, Err(Error::Writer)));
        drop(writer);
        let refused = location.write(&name, WriteMode::Whole).await;
        assert!(matches!(refused, Err(Error::Busy(busy)) if busy == name));
        drop(resume);
        drop(write_when_free(&location, &name).await);
    }

    #[tokio::test]
    #[expect(
        clippy::await_holding_lock,
        reason = "the lock pauses the operation under test"
    )]
    async fn a_dropped_finish_or_abort_keeps_the_file_until_it_ends() {
        let folder = Folder::new("dropped-end");
        let location = FolderLocation::new(LocationId::new("disk"), &folder.0);
        for end in ["finish", "abort"] {
            let name = path(end);
            let writer = location.write(&name, WriteMode::Whole).await.unwrap();
            let mut ending = if end == "finish" {
                // A folder in the way makes it fail and clean up, which waits for the lock as
                // `abort` does.
                fs::create_dir(folder.0.join(end)).unwrap();
                writer.finish()
            } else {
                writer.abort()
            };
            let folders = location.root.folders.lock().unwrap();
            start(&mut ending).await;
            drop(ending);
            let refused = location.write(&name, WriteMode::Whole).await;
            assert!(matches!(refused, Err(Error::Busy(busy)) if busy == name));
            drop(folders);
            drop(write_when_free(&location, &name).await);
        }
    }

    #[tokio::test]
    async fn abort_removes_what_was_written_and_keeps_a_replaced_file() {
        let folder = Folder::new("abort");
        let location = folder.location();
        let mut growing = location
            .write(&path("recordings/cam/1"), WriteMode::Growing)
            .await
            .unwrap();
        growing.append(Bytes::from_static(b"data")).await.unwrap();
        growing.abort().await.unwrap();
        assert!(!folder.0.join("recordings").exists());

        put(&*location, "events/1", b"old").await;
        let whole = location
            .write(&path("events/1"), WriteMode::Whole)
            .await
            .unwrap();
        whole.abort().await.unwrap();
        assert_eq!(read(&*location, "events/1", 0..3).await.unwrap(), b"old");
        assert_eq!(fs::read_dir(folder.0.join("events")).unwrap().count(), 1);
    }

    #[tokio::test]
    async fn a_whole_file_that_cannot_finish_leaves_nothing_behind() {
        let folder = Folder::new("unfinished");
        let location = folder.location();
        let writer = location
            .write(&path("name"), WriteMode::Whole)
            .await
            .unwrap();
        fs::create_dir(folder.0.join("name")).unwrap();
        assert!(matches!(writer.finish().await, Err(Error::Io(_))));
        assert_eq!(fs::read_dir(&folder.0).unwrap().count(), 1);
    }

    #[tokio::test]
    async fn a_failed_append_stops_the_writer() {
        let folder = Folder::new("failed");
        let location = FolderLocation::new(LocationId::new("disk"), &folder.0);
        let name = path("recordings/1");
        let mut writer =
            FolderWriter::create(Arc::clone(&location.root), &name, WriteMode::Growing).unwrap();
        // A descriptor that is only open for reading refuses the write.
        writer.file = Some(File::open(&writer.path).unwrap());
        let bytes = Bytes::from_static(b"data");
        assert!(matches!(
            writer.append(bytes.clone()).await,
            Err(Error::Io(_))
        ));
        assert!(matches!(writer.append(bytes).await, Err(Error::Writer)));
        assert!(matches!(writer.sync().await, Err(Error::Writer)));
        assert!(matches!(
            Box::new(writer).finish().await,
            Err(Error::Writer)
        ));
        assert_eq!(list(&location, "recordings").await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn a_long_range_arrives_whole_and_in_order() {
        let folder = Folder::new("chunks");
        let location = folder.location();
        let data: Vec<u8> = (0..CHUNK * 2 + 100).map(|n| (n % 251) as u8).collect();
        fs::write(folder.0.join("file"), &data).unwrap();
        let end = data.len() as u64;
        assert_eq!(read(&*location, "file", 7..end).await.unwrap(), data[7..]);
        assert_eq!(read(&*location, "file", end..end).await.unwrap(), b"");
    }

    #[tokio::test]
    async fn reads_outside_the_file_or_of_no_file_are_refused() {
        let folder = Folder::new("range");
        let location = folder.location();
        put(&*location, "file", b"four").await;
        #[expect(clippy::reversed_empty_ranges, reason = "a reversed range is refused")]
        for range in [0..5, 5..6, 3..2] {
            assert!(matches!(
                read(&*location, "file", range).await,
                Err(Error::Range { size: 4, .. })
            ));
        }
        assert!(matches!(
            read(&*location, "gone", 0..1).await,
            Err(Error::NotFound(name)) if name == path("gone")
        ));
    }

    #[tokio::test]
    async fn a_listing_holds_the_files_at_every_depth_and_no_hidden_ones() {
        let folder = Folder::new("list");
        let location = folder.location();
        for name in ["rec/a/1", "rec/a/b/2", "rec/3", "other/4"] {
            put(&*location, name, b"12").await;
        }
        fs::write(folder.0.join("rec/.hidden"), b"").unwrap();
        fs::create_dir(folder.0.join("rec/empty")).unwrap();
        assert_eq!(
            list(&*location, "rec").await.unwrap(),
            ["rec/3", "rec/a/1", "rec/a/b/2"].map(|name| (name.to_owned(), 2))
        );
        assert_eq!(list(&*location, "nothing").await.unwrap(), []);
    }

    #[tokio::test]
    async fn a_listing_goes_through_a_linked_folder() {
        let folder = Folder::new("linked");
        let elsewhere = Folder::new("elsewhere");
        let location = folder.location();
        fs::create_dir(folder.0.join("rec")).unwrap();
        std::os::unix::fs::symlink(&elsewhere.0, folder.0.join("rec/cam")).unwrap();
        put(&*location, "rec/cam/1", b"footage").await;
        assert_eq!(
            list(&*location, "rec").await.unwrap(),
            [("rec/cam/1".to_owned(), 7)]
        );
    }

    #[tokio::test]
    async fn delete_removes_the_file_and_the_folders_it_leaves_empty() {
        let folder = Folder::new("delete");
        let location = folder.location();
        put(&*location, "rec/a/b/1", b"1").await;
        put(&*location, "rec/2", b"2").await;
        location.delete(&path("rec/a/b/1")).await.unwrap();
        assert!(!folder.0.join("rec/a").exists());
        assert_eq!(read(&*location, "rec/2", 0..1).await.unwrap(), b"2");
        location.delete(&path("rec/a/b/1")).await.unwrap();
        location.delete(&path("rec/2")).await.unwrap();
        assert_eq!(fs::read_dir(&folder.0).unwrap().count(), 0);
    }

    #[tokio::test]
    async fn a_missing_root_is_an_error_and_is_not_created() {
        let folder = Folder::new("missing");
        let root = folder.0.join("unplugged");
        let location = FolderLocation::new(LocationId::new("usb"), &root);
        for mode in [WriteMode::Growing, WriteMode::Whole] {
            assert!(matches!(
                location.write(&path("rec/1"), mode).await,
                Err(Error::Io(_))
            ));
        }
        assert!(matches!(
            read(&location, "rec/1", 0..1).await,
            Err(Error::Io(_))
        ));
        assert!(matches!(list(&location, "rec").await, Err(Error::Io(_))));
        assert!(matches!(
            location.delete(&path("rec/1")).await,
            Err(Error::Io(_))
        ));
        assert!(matches!(location.space().await, Err(Error::Io(_))));
        assert!(!root.exists());
    }

    #[tokio::test]
    async fn space_is_that_of_the_file_system() {
        let folder = Folder::new("space");
        let space = folder.location().space().await.unwrap();
        assert!(space.total > 0);
        assert!(space.free <= space.total);
    }
}
