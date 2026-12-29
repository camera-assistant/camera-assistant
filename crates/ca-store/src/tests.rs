use super::*;
use std::fs;
use std::os::unix::fs::{DirBuilderExt as _, PermissionsExt as _, symlink};
use std::path::PathBuf;

struct Directory(PathBuf);

impl Directory {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!("ca-store-{name}-{}", std::process::id()));
        fs::DirBuilder::new().mode(0o700).create(&path).unwrap();
        Self(path)
    }
}

impl Drop for Directory {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

#[test]
fn migrations_run_in_order_and_advance_each_version() {
    let mut doc = Document::from_iter([(VERSION.into(), 0.into()), ("port".into(), 42.into())]);
    let second = |doc: &mut Document| {
        assert_eq!(doc[VERSION], 1);
        assert_eq!(doc["settings"]["port"], 42);
        doc.insert("added".into(), true.into());
    };
    let steps = [MIGRATIONS[0], second];
    assert!(migrate(&mut doc, &steps).unwrap());
    assert_eq!(doc[VERSION], 2);
    assert!(!migrate(&mut doc, &steps).unwrap());
    assert_eq!(doc["added"], true);
}

#[test]
fn atomic_replacements_keep_documents_separate_and_private() {
    let dir = Directory::new("save");
    let mut store = Store::open(&dir.0).unwrap();
    assert_eq!(store.config()[VERSION], 1);
    assert!(store.secrets().is_empty());
    store
        .save_settings(Document::from_iter([("port".into(), 42.into())]))
        .unwrap();
    store
        .save_secrets(Document::from_iter([("sentinel".into(), 17.into())]))
        .unwrap();
    let reopened = Store::open(&dir.0).unwrap();
    assert_eq!(reopened.config()["settings"]["port"], 42);
    assert_eq!(reopened.secrets()["sentinel"], 17);
    assert!(
        !fs::read_to_string(dir.0.join(CONFIG))
            .unwrap()
            .contains("sentinel")
    );
    let path = dir.0.join(SECRETS);
    assert_eq!(path.metadata().unwrap().mode() & 0o777, 0o600);
    fs::set_permissions(path, fs::Permissions::from_mode(0o644)).unwrap();
    assert!(matches!(
        Store::open(&dir.0),
        Err(Error::Permissions(SECRETS))
    ));
}

#[test]
fn bad_input_is_never_logged_or_overwritten() {
    let dir = Directory::new("bad");
    let config = dir.0.join(CONFIG);
    for bad in [
        "[]",
        "{}",
        r#"{"schema_version":"sentinel"}"#,
        r#"{"schema_version":1}"#,
        r#"{"schema_version":1,"settings":[]}"#,
        r#"{"schema_version":7}"#,
    ] {
        fs::write(&config, bad).unwrap();
        let err = Store::open(&dir.0).err().unwrap();
        assert!(!err.to_string().contains("sentinel"));
        assert_eq!(fs::read_to_string(&config).unwrap(), bad);
        assert!(!dir.0.join(SECRETS).exists());
    }
    fs::write(&config, r#"{"schema_version":0}"#).unwrap();
    let secret = dir.0.join(SECRETS);
    fs::write(&secret, b"sentinel").unwrap();
    fs::set_permissions(&secret, fs::Permissions::from_mode(0o600)).unwrap();
    assert!(matches!(Store::open(&dir.0), Err(Error::Invalid(SECRETS))));
    assert_eq!(
        fs::read_to_string(config).unwrap(),
        r#"{"schema_version":0}"#
    );
}

#[test]
fn unsafe_directories_and_symlinks_are_refused() {
    let dir = Directory::new("unsafe");
    fs::set_permissions(&dir.0, fs::Permissions::from_mode(0o755)).unwrap();
    assert!(matches!(Store::open(&dir.0), Err(Error::Directory)));
    fs::set_permissions(&dir.0, fs::Permissions::from_mode(0o700)).unwrap();
    symlink("missing", dir.0.join(SECRETS)).unwrap();
    assert!(Store::open(&dir.0).is_err());
    assert!(!dir.0.join("missing").exists());
}

#[test]
fn crash_before_rename_preserves_previous_document() {
    const CHILD: &str = "CA_STORE_CRASH_TEST";
    if let Some(path) = std::env::var_os(CHILD) {
        let dir = File::open(path).unwrap();
        dir.lock().unwrap();
        install(&dir, SECRETS, &Document::new(), || std::process::exit(73)).unwrap();
        panic!("rename unexpectedly completed");
    }
    let dir = Directory::new("crash");
    let mut store = Store::open(&dir.0).unwrap();
    store
        .save_secrets(Document::from_iter([("old".into(), true.into())]))
        .unwrap();
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "tests::crash_before_rename_preserves_previous_document",
        ])
        .env(CHILD, &dir.0)
        .status()
        .unwrap();
    assert_eq!(status.code(), Some(73));
    let mut recovered = Store::open(&dir.0).unwrap();
    assert!(!dir.0.join(".secrets.json.tmp").exists());
    assert_eq!(recovered.secrets()["old"], true);
    recovered.save_secrets(Document::new()).unwrap();
    assert!(Store::open(&dir.0).unwrap().secrets().is_empty());
}

#[test]
fn a_stale_writer_cannot_overwrite_a_newer_schema() {
    let dir = Directory::new("stale");
    let mut store = Store::open(&dir.0).unwrap();
    let path = dir.0.join(CONFIG);
    let newer = r#"{"schema_version":999}"#;
    fs::write(&path, newer).unwrap();
    assert!(matches!(
        store.save_settings(Document::new()),
        Err(Error::Changed(CONFIG))
    ));
    assert_eq!(fs::read_to_string(path).unwrap(), newer);
    assert!(matches!(
        Store::open(&dir.0),
        Err(Error::Newer {
            found: 999,
            supported: 1
        })
    ));
}

#[test]
fn failed_directory_sync_reports_error_but_keeps_the_installed_snapshot() {
    let dir = Directory::new("sync");
    let mut store = Store::open(&dir.0).unwrap();
    for (name, snapshot) in [(CONFIG, &mut store.config), (SECRETS, &mut store.secrets)] {
        let mut updated = snapshot.clone();
        updated.insert("marker".into(), true.into());
        let result = save(&store.directory, name, snapshot, updated, |_| {
            Err(io::Error::other("sync failed"))
        });
        assert!(matches!(result, Err(Error::Io(_))));
        assert_eq!(snapshot["marker"], true);
        assert_eq!(
            read(&store.directory, name).unwrap().as_ref(),
            Some(&*snapshot)
        );
    }
    store.save_settings(Document::new()).unwrap();
    store.save_secrets(Document::new()).unwrap();
}
