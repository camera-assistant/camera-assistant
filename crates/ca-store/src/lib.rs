//! Persistent JSON documents for core services. The store owns filesystem
//! operations and schema upgrades, independent of networking and cameras.
//! A writer serializes updates across documents. Each rename is individually
//! durable, so callers must still order writes for recovery after a crash.

use std::fs::File;
use std::io::{self, BufWriter, Write};
use std::os::unix::fs::MetadataExt as _;
use std::path::Path;

use rustix::fs::{AtFlags, Mode, OFlags, open, openat, renameat, unlinkat};
use serde_json::{Map, Value};
use thiserror::Error;

/// A document's top-level fields. Never log a document or parser input.
pub type Document = Map<String, Value>;

const CONFIG: &str = "config.json";
const SECRETS: &str = "secrets.json";
const VERSION: &str = "schema_version";

/// Persistent state failures never include JSON values other than the version.
#[derive(Debug, Error)]
pub enum Error {
    #[error("data directory must be private and owned by the current user")]
    Directory,
    #[error(
        "{0} must be a regular file owned by the current user (0600 required for secrets.json)"
    )]
    Permissions(&'static str),
    #[error("{0} must contain a valid JSON object")]
    Invalid(&'static str),
    #[error("config.json requires an unsigned integer schema_version")]
    Version,
    #[error("config.json schema_version {found} is newer than supported version {supported}")]
    Newer { found: u64, supported: u64 },
    #[error("{0} changed since it was loaded")]
    Changed(&'static str),
    #[error("persistent storage I/O failed: {0}")]
    Io(#[from] io::Error),
}

impl From<rustix::io::Errno> for Error {
    fn from(error: rustix::io::Errno) -> Self {
        Self::Io(error.into())
    }
}

/// Index n upgrades version n to n + 1. Version zero held settings at
/// the top level. Version one separates them from future registry fields.
const MIGRATIONS: &[fn(&mut Document)] = &[|document| {
    document.remove(VERSION);
    let settings = std::mem::take(document);
    document.insert("settings".into(), Value::Object(settings));
}];

fn migrate(document: &mut Document, steps: &[fn(&mut Document)]) -> Result<bool, Error> {
    let found = document
        .get(VERSION)
        .and_then(Value::as_u64)
        .ok_or(Error::Version)?;
    let supported = steps.len() as u64;
    if found > supported {
        return Err(Error::Newer { found, supported });
    }
    for (index, step) in steps.iter().enumerate().skip(found as usize) {
        step(document);
        document.insert(VERSION.into(), Value::from(index + 1));
    }
    Ok(found < supported)
}

/// Loaded documents deliberately have no Debug implementation.
pub struct Store {
    directory: File,
    config: Document,
    secrets: Document,
}

impl Store {
    /// Open an existing private directory. Validate both documents before
    /// changing either. A missing pair starts with empty settings and secrets.
    pub fn open(path: &Path) -> Result<Self, Error> {
        // Like the TLS identity, follow the operator's directory path and
        // validate its opened target. Document names still use NOFOLLOW.
        let directory = File::from(open(
            path,
            OFlags::DIRECTORY | OFlags::CLOEXEC | OFlags::RDONLY,
            Mode::empty(),
        )?);
        let meta = directory.metadata()?;
        if meta.uid() != rustix::process::geteuid().as_raw() || meta.mode() & 0o077 != 0 {
            return Err(Error::Directory);
        }
        directory.try_lock().map_err(io::Error::from)?;
        let existing = read(&directory, CONFIG)?;
        let fresh = existing.is_none();
        let mut config =
            existing.unwrap_or_else(|| Document::from_iter([(VERSION.into(), Value::from(0))]));
        let migrated = migrate(&mut config, MIGRATIONS)?;
        if config
            .get("settings")
            .is_none_or(|settings| !settings.is_object())
        {
            return Err(Error::Invalid(CONFIG));
        }
        let secrets = match read(&directory, SECRETS)? {
            Some(data) => data,
            None => {
                let empty = Document::new();
                install(&directory, SECRETS, &empty, || {})?;
                directory.sync_all()?;
                empty
            }
        };
        if fresh || migrated {
            install(&directory, CONFIG, &config, || {})?;
            directory.sync_all()?;
            tracing::info!(
                fresh,
                schema_version = MIGRATIONS.len(),
                "persistent settings initialized"
            );
        }
        for name in [CONFIG, SECRETS] {
            remove_staging(&directory, name)?;
        }
        directory.unlock()?;
        Ok(Self {
            directory,
            config,
            secrets,
        })
    }

    pub fn config(&self) -> &Document {
        &self.config
    }

    pub fn secrets(&self) -> &Document {
        &self.secrets
    }

    /// Confirm pending renames before retiring data an older configuration
    /// might still need after a crash.
    pub fn sync_directory(&self) -> Result<(), Error> {
        self.directory.sync_all()?;
        Ok(())
    }

    /// Hold the directory lock across related writes. Check both snapshots
    /// under it, including when a store was opened before a competing edit.
    pub fn writer(&mut self) -> Result<Writer<'_>, Error> {
        // A separate open file description releases flock on drop, including
        // early returns. Duplicating the store descriptor would share its lock.
        let directory = File::from(openat(
            &self.directory,
            ".",
            OFlags::DIRECTORY | OFlags::CLOEXEC | OFlags::RDONLY,
            Mode::empty(),
        )?);
        directory.try_lock().map_err(io::Error::from)?;
        for (name, expected) in [(CONFIG, &self.config), (SECRETS, &self.secrets)] {
            if read(&directory, name)?.as_ref() != Some(expected) {
                return Err(Error::Changed(name));
            }
        }
        Ok(Writer {
            directory,
            store: self,
        })
    }

    pub fn save_settings(&mut self, settings: Document) -> Result<(), Error> {
        self.writer()?.save_settings(settings)
    }

    pub fn save_secrets(&mut self, secrets: Document) -> Result<(), Error> {
        self.writer()?.save_secrets(secrets)
    }
}

/// Exclusive access until dropped. Reads reflect each successful rename.
pub struct Writer<'a> {
    directory: File,
    store: &'a mut Store,
}

impl std::ops::Deref for Writer<'_> {
    type Target = Store;
    fn deref(&self) -> &Store {
        self.store
    }
}

impl Writer<'_> {
    /// Replace the current settings without changing the schema version.
    pub fn save_settings(&mut self, settings: Document) -> Result<(), Error> {
        let mut config = self.config.clone();
        config.insert("settings".into(), Value::Object(settings));
        save(
            &self.directory,
            CONFIG,
            &mut self.store.config,
            config,
            File::sync_all,
        )
    }

    pub fn save_secrets(&mut self, secrets: Document) -> Result<(), Error> {
        save(
            &self.directory,
            SECRETS,
            &mut self.store.secrets,
            secrets,
            File::sync_all,
        )
    }
}

/// Rename makes the new document visible even if durability confirmation
/// fails. Advance the snapshot before sync can fail. The caller holds the directory lock.
fn save(
    dir: &File,
    name: &'static str,
    snapshot: &mut Document,
    data: Document,
    sync: impl FnOnce(&File) -> io::Result<()>,
) -> Result<(), Error> {
    install(dir, name, &data, || {})?;
    *snapshot = data;
    sync(dir)?;
    Ok(())
}

fn read(dir: &File, name: &'static str) -> Result<Option<Document>, Error> {
    let flags = OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC;
    let file = match openat(dir, name, flags, Mode::empty()) {
        Ok(fd) => File::from(fd),
        Err(rustix::io::Errno::NOENT) => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let meta = file.metadata()?;
    if !meta.is_file()
        || meta.uid() != rustix::process::geteuid().as_raw()
        || (name == SECRETS && meta.mode() & 0o7777 != 0o600)
    {
        return Err(Error::Permissions(name));
    }
    serde_json::from_reader(io::BufReader::new(file))
        .map(Some)
        .map_err(|_| Error::Invalid(name))
}

fn remove_staging(dir: &File, name: &str) -> Result<String, Error> {
    let partial = format!(".{name}.tmp");
    match unlinkat(dir, &partial, AtFlags::empty()) {
        Ok(()) | Err(rustix::io::Errno::NOENT) => {}
        Err(error) => return Err(error.into()),
    }
    Ok(partial)
}

/// The caller holds the directory lock. Remove only a stale staging name,
/// never follow it. The caller must sync the directory after installation.
fn install(
    dir: &File,
    name: &'static str,
    data: &Document,
    before_rename: impl FnOnce(),
) -> Result<(), Error> {
    let partial = remove_staging(dir, name)?;
    let fd = openat(
        dir,
        &partial,
        OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::CLOEXEC,
        Mode::RUSR | Mode::WUSR,
    )?;
    rustix::fs::fchmod(&fd, Mode::RUSR | Mode::WUSR)?;
    let mut writer = BufWriter::new(File::from(fd));
    serde_json::to_writer(&mut writer, data).map_err(io::Error::other)?;
    writer.flush()?;
    writer.get_ref().sync_all()?;
    before_rename();
    renameat(dir, &partial, dir, name)?;
    Ok(())
}

#[cfg(test)]
mod tests;
