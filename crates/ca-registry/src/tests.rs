use super::*;
use std::fs;
use std::os::unix::fs::DirBuilderExt;
use std::sync::mpsc;

const LIMITS: Limits = Limits {
    streams: 2,
    prerecord_ms: 5000,
    url_chars: 4096,
};
fn input() -> Input {
    Input {
        name: "Front".into(),
        enabled: true,
        external_ids: BTreeMap::new(),
        source: Source::Rtsp {
            main: "rtsp://reader:sentinel%40pw@cam/main".into(),
            sub: Some("rtsps://cam/sub".into()),
        },
        recording: Recording {
            mode: Mode::Events,
            streams: vec![Stream::Main],
            pre_roll: 3,
        },
    }
}

#[test]
fn recording_edits_preserve_the_worker_group_and_events_never_include_credentials() {
    let (tx, rx) = mpsc::channel();
    let mut registry = Registry::open(None, false, LIMITS, move |d| tx.send(d).unwrap()).unwrap();
    let mut events = registry.subscribe();
    let camera = registry.add(Owner::HomeAssistant, input(), None).unwrap();
    let id = camera.id();
    let first = rx.recv().unwrap();
    assert_eq!(first.len(), 2);
    assert!(first[0].recording);
    assert!(!first[1].recording);
    assert_eq!(first[1].prerecord_ms, 0);
    assert_eq!(first[0].prerecord_ms, 3000);
    assert!(first[0].address.contains("reader:sentinel%40pw@"));
    let answer = serde_json::to_string(&camera).unwrap();
    assert!(!answer.contains("sentinel") && !answer.contains("reader"));
    assert!(matches!(
        registry.update(Owner::Local, id, input(), None),
        Err(Error::Owner)
    ));
    assert!(matches!(
        registry.remove(Owner::Local, id),
        Err(Error::Owner)
    ));
    assert!(matches!(
        registry.clear_credentials(Owner::Local, id),
        Err(Error::Owner)
    ));
    let mut recording = input().recording;
    recording.streams.push(Stream::Sub);
    registry.set_recording(Owner::Local, id, recording).unwrap();
    let both = rx.recv().unwrap();
    assert_eq!(both.len(), 2);
    assert_eq!(both[0].stream_id, first[0].stream_id);
    assert_eq!(both[0].worker_group, first[0].worker_group);
    assert!(both.iter().all(|s| s.recording));
    assert_eq!(both[0].worker_group, both[1].worker_group);
    assert!(both[1].address.starts_with("rtsps://reader:sentinel%40pw@"));
    registry.remove(Owner::HomeAssistant, id).unwrap();
    assert!(rx.recv().unwrap().is_empty());
    for kind in ["camera_added", "camera_updated", "camera_removed"] {
        assert_eq!(
            serde_json::to_value(events.try_recv().unwrap()).unwrap(),
            serde_json::json!({"type":kind,"id":id})
        );
    }
    assert!(events.try_recv().is_err());
}

#[test]
fn invalid_inputs_do_not_publish_or_leak_secrets() {
    let mut registry = Registry::open(None, false, LIMITS, |_| panic!()).unwrap();
    let mut bad = input();
    bad.source = Source::Rtsp {
        main: "rtsp://u:sentinel@cam/m".into(),
        sub: Some("rtsp://u:other@cam/s".into()),
    };
    let err = registry.add(Owner::Local, bad, None).err().unwrap();
    assert!(matches!(err, Error::Conflict));
    assert!(!format!("{err:?} {err}").contains("sentinel"));
    let mut bad = input();
    bad.recording.pre_roll = u32::MAX;
    assert!(registry.add(Owner::Local, bad, None).is_err());
    for source in [
        Source::Matter { node_id: 0 },
        Source::Rtsp {
            main: "http://u:sentinel@cam".into(),
            sub: None,
        },
    ] {
        assert!(
            registry
                .add(Owner::Local, Input { source, ..input() }, None)
                .is_err()
        );
    }
    assert_eq!(registry.cameras().count(), 0);
}

#[test]
fn off_disabled_and_matter_have_no_rtsp_demand() {
    let (tx, rx) = mpsc::channel();
    let mut registry = Registry::open(None, false, LIMITS, move |d| tx.send(d).unwrap()).unwrap();
    let mut camera = input();
    camera.recording.mode = Mode::Off;
    let first = registry.add(Owner::Local, camera, None).unwrap();
    let off = rx.recv().unwrap();
    assert_eq!(off.len(), 2);
    assert!(off.iter().all(|s| !s.recording && s.prerecord_ms == 0));
    let other = Input {
        source: Source::Rtsp {
            main: "rtsp://second/main".into(),
            sub: None,
        },
        ..input()
    };
    assert!(matches!(
        registry.add(Owner::Local, other, None),
        Err(Error::Invalid)
    ));
    assert!(rx.try_recv().is_err());
    registry
        .update(
            Owner::Local,
            first.id(),
            Input {
                enabled: false,
                ..input()
            },
            None,
        )
        .unwrap();
    registry
        .add(
            Owner::Local,
            Input {
                source: Source::Matter { node_id: 42 },
                ..input()
            },
            None,
        )
        .unwrap();
    assert!(rx.recv().unwrap().is_empty());
    assert!(rx.recv().unwrap().is_empty());
    assert_eq!(registry.cameras().count(), 2);
}

#[test]
fn failed_configuration_install_keeps_old_credentials_and_read_only_restart_replays_them() {
    let dir = std::env::temp_dir().join(identifier().unwrap());
    fs::DirBuilder::new().mode(0o700).create(&dir).unwrap();
    let mut registry =
        Registry::open(Some(Store::open(&dir).unwrap()), false, LIMITS, |_| {}).unwrap();
    let camera = registry.add(Owner::Local, input(), None).unwrap();
    assert!(
        !fs::read_to_string(dir.join("config.json"))
            .unwrap()
            .contains("sentinel")
    );
    assert!(
        fs::read_to_string(dir.join("secrets.json"))
            .unwrap()
            .contains("sentinel@pw")
    );
    fs::create_dir(dir.join(".config.json.tmp")).unwrap();
    let changed = Input {
        source: Source::Rtsp {
            main: "rtsp://reader:changed@cam/main".into(),
            sub: None,
        },
        ..input()
    };
    assert!(matches!(
        registry.update(Owner::Local, camera.id(), changed, None),
        Err(Error::Store(_))
    ));
    fs::remove_dir(dir.join(".config.json.tmp")).unwrap();
    drop(registry);
    let (tx, rx) = mpsc::channel();
    let mut loaded = Registry::open(Some(Store::open(&dir).unwrap()), true, LIMITS, move |v| {
        tx.send(v).unwrap()
    })
    .unwrap();
    assert!(rx.recv().unwrap()[0].address.contains("sentinel%40pw"));
    assert!(matches!(
        loaded.remove(Owner::Local, camera.id()),
        Err(Error::ReadOnly)
    ));
    let mut writable =
        Registry::open(Some(Store::open(&dir).unwrap()), false, LIMITS, |_| {}).unwrap();
    writable
        .clear_credentials(Owner::Local, camera.id())
        .unwrap();
    assert_eq!(
        fs::read_to_string(dir.join("secrets.json")).unwrap(),
        r#"{"cameras":{}}"#
    );
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn changing_an_endpoint_never_forwards_a_saved_password() {
    let (tx, rx) = mpsc::channel();
    let mut registry = Registry::open(None, false, LIMITS, move |d| tx.send(d).unwrap()).unwrap();
    let id = registry.add(Owner::Local, input(), None).unwrap().id;
    let _initial = rx.recv().unwrap();
    let replacement = |host: &str| Input {
        source: Source::Rtsp {
            main: format!("rtsp://{host}/new"),
            sub: None,
        },
        ..input()
    };
    assert!(matches!(
        registry.update(Owner::Local, &id, replacement("other"), None),
        Err(Error::NewEndpoint)
    ));
    assert!(rx.try_recv().is_err());
    registry
        .update(Owner::Local, &id, replacement("cam"), None)
        .unwrap();
    assert!(rx.recv().unwrap()[0].address.contains("sentinel%40pw"));
    registry
        .update(
            Owner::Local,
            &id,
            replacement("other"),
            Some(Credentials::new("u".into(), "new".into())),
        )
        .unwrap();
    assert_eq!(rx.recv().unwrap()[0].address, "rtsp://u:new@other/new");
}

#[test]
fn an_edit_preserves_the_other_camera_and_invalid_changes_publish_nothing() {
    let (tx, rx) = mpsc::channel();
    let mut registry = Registry::open(None, false, LIMITS, move |d| tx.send(d).unwrap()).unwrap();
    let first = registry
        .add(
            Owner::Local,
            Input {
                source: Source::Rtsp {
                    main: "rtsp://first/main".into(),
                    sub: None,
                },
                ..input()
            },
            None,
        )
        .unwrap();
    let _initial = rx.recv().unwrap();
    let second = registry
        .add(
            Owner::Local,
            Input {
                source: Source::Rtsp {
                    main: "rtsp://second/main".into(),
                    sub: None,
                },
                ..input()
            },
            None,
        )
        .unwrap();
    let both = rx.recv().unwrap();
    let mut recording = input().recording;
    recording.streams.push(Stream::Sub);
    for camera in [&first, &second] {
        assert!(matches!(
            registry.set_recording(Owner::Local, camera.id(), recording.clone()),
            Err(Error::Invalid)
        ));
    }
    assert!(rx.try_recv().is_err());
    registry.remove(Owner::Local, first.id()).unwrap();
    let remaining = rx.recv().unwrap();
    assert_eq!(remaining.len(), 1);
    assert_eq!(
        remaining[0].worker_group,
        both.iter()
            .find(|s| s.stream_id.starts_with(second.id()))
            .unwrap()
            .worker_group
    );
}

#[test]
fn invalid_tls_host_never_reaches_disk_or_demand() {
    let dir = std::env::temp_dir().join(identifier().unwrap());
    fs::DirBuilder::new().mode(0o700).create(&dir).unwrap();
    let (tx, rx) = mpsc::channel();
    let mut registry = Registry::open(Some(Store::open(&dir).unwrap()), false, LIMITS, move |d| {
        tx.send(d).unwrap()
    })
    .unwrap();
    assert!(rx.recv().unwrap().is_empty());
    let mut bad = input();
    bad.source = Source::Rtsp {
        main: "rtsp://reader:sentinel@cam/main".into(),
        sub: Some("rtsps://a!b/".into()),
    };
    assert!(matches!(
        registry.add(Owner::Local, bad, None),
        Err(Error::Invalid)
    ));
    assert!(rx.try_recv().is_err());
    let stored = Store::open(&dir).unwrap();
    assert!(stored.secrets().is_empty());
    assert!(stored.config()["settings"].get("cameras").is_none());
    for address in ["rtsps://cam.local/", "rtsps://[::1]/"] {
        assert!(parse(address).is_ok());
    }
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn uncertain_config_keeps_old_credentials_through_the_next_staging_write() {
    let dir = std::env::temp_dir().join(identifier().unwrap());
    fs::DirBuilder::new().mode(0o700).create(&dir).unwrap();
    let mut registry =
        Registry::open(Some(Store::open(&dir).unwrap()), false, LIMITS, |_| {}).unwrap();
    registry.add(Owner::Local, input(), None).unwrap();
    // The visible configuration removed the camera, but sync failed.
    cleanup(&Records::new(), &mut registry.secrets, None, false);
    registry.secrets.insert(
        identifier().unwrap(),
        Credentials::new("u".into(), "next".into()),
    );
    write_secrets(
        &mut registry.store.as_mut().unwrap().writer().unwrap(),
        &registry.secrets,
    )
    .unwrap();
    // Recovery with the previous configuration still has its password.
    let loaded = Registry::open(Some(Store::open(&dir).unwrap()), false, LIMITS, |d| {
        assert!(d[0].address.contains("sentinel%40pw"));
    })
    .unwrap();
    assert_eq!(loaded.secrets.len(), 1);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn cleanup_failure_preserves_active_demand_and_retries_on_the_next_edit() {
    let dir = std::env::temp_dir().join(identifier().unwrap());
    fs::DirBuilder::new().mode(0o700).create(&dir).unwrap();
    let mut registry =
        Registry::open(Some(Store::open(&dir).unwrap()), false, LIMITS, |_| {}).unwrap();
    let camera = registry.add(Owner::Local, input(), None).unwrap();
    let mut store = registry.store.take().unwrap();
    registry.secrets.insert(
        identifier().unwrap(),
        Credentials::new("u".into(), "unused".into()),
    );
    write_secrets(&mut store.writer().unwrap(), &registry.secrets).unwrap();
    // Prevent the cleanup write after the store has opened successfully.
    let staging = dir.join(".secrets.json.tmp");
    fs::create_dir(&staging).unwrap();
    let (tx, rx) = mpsc::channel();
    let mut loaded =
        Registry::open(Some(store), false, LIMITS, move |d| tx.send(d).unwrap()).unwrap();
    assert!(rx.recv().unwrap()[0].address.contains("sentinel%40pw"));
    fs::remove_dir(staging).unwrap();
    loaded
        .set_recording(Owner::Local, camera.id(), input().recording)
        .unwrap();
    let stored = Store::open(&dir).unwrap();
    assert_eq!(stored.secrets()["cameras"].as_object().unwrap().len(), 1);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_second_registry_cannot_clean_up_an_in_progress_credential_generation() {
    let dir = std::env::temp_dir().join(identifier().unwrap());
    fs::DirBuilder::new().mode(0o700).create(&dir).unwrap();
    let mut original = Store::open(&dir).unwrap();
    let before = Store::open(&dir).unwrap();
    let mut pending = Registry::open(None, false, LIMITS, |_| {}).unwrap();
    pending.add(Owner::Local, input(), None).unwrap();
    let mut writer = original.writer().unwrap();
    write_secrets(&mut writer, &pending.secrets).unwrap();

    // The staged revision has no reference yet. Neither a fresh load nor
    // a previously opened handle can acquire the cleanup lock.
    assert!(
        matches!(Store::open(&dir),Err(ca_store::Error::Io(e)) if e.kind()==std::io::ErrorKind::WouldBlock)
    );
    assert!(
        matches!(Registry::open(Some(before),false,LIMITS,|_|panic!()),Err(Error::Store(ca_store::Error::Io(e))) if e.kind()==std::io::ErrorKind::WouldBlock)
    );
    let mut settings = ca_store::Document::new();
    settings.insert(
        "cameras".into(),
        serde_json::to_value(&pending.records).unwrap(),
    );
    writer.save_settings(settings).unwrap();
    assert!(Store::open(&dir).is_err());
    drop(writer);
    let loaded = Registry::open(Some(Store::open(&dir).unwrap()), false, LIMITS, |d| {
        assert!(d[0].address.contains("sentinel%40pw"));
    })
    .unwrap();
    assert_eq!(loaded.cameras().count(), 1);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn stale_cleanup_cannot_delete_a_generation_committed_since_loading() {
    let dir = std::env::temp_dir().join(identifier().unwrap());
    fs::DirBuilder::new().mode(0o700).create(&dir).unwrap();
    let mut original = Store::open(&dir).unwrap();
    let mut pending = Registry::open(None, false, LIMITS, |_| {}).unwrap();
    pending.add(Owner::Local, input(), None).unwrap();
    // A writer crashed after staging. Recovery may inspect this snapshot,
    // but its cleanup must recheck the configuration before deleting anything.
    write_secrets(&mut original.writer().unwrap(), &pending.secrets).unwrap();
    let stale = Store::open(&dir).unwrap();
    let mut settings = ca_store::Document::new();
    settings.insert(
        "cameras".into(),
        serde_json::to_value(&pending.records).unwrap(),
    );
    original.save_settings(settings).unwrap();
    assert!(matches!(
        Registry::open(Some(stale), false, LIMITS, |_| panic!()),
        Err(Error::Store(ca_store::Error::Changed("config.json")))
    ));
    let loaded = Registry::open(Some(Store::open(&dir).unwrap()), false, LIMITS, |_| {}).unwrap();
    assert_eq!(loaded.cameras().count(), 1);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn matter_ids_remain_numeric_on_disk_and_exact_on_restart() {
    let dir = std::env::temp_dir().join(identifier().unwrap());
    fs::DirBuilder::new().mode(0o700).create(&dir).unwrap();
    let open = || Registry::open(Some(Store::open(&dir).unwrap()), false, LIMITS, |_| {}).unwrap();
    let mut registry = open();
    let camera = registry
        .add(
            Owner::Local,
            Input {
                source: Source::Matter { node_id: u64::MAX },
                ..input()
            },
            None,
        )
        .unwrap();
    drop(registry);
    let config: Value =
        serde_json::from_slice(&fs::read(dir.join("config.json")).unwrap()).unwrap();
    assert_eq!(
        config["settings"]["cameras"][camera.id()]["streams"]["node_id"].as_u64(),
        Some(u64::MAX)
    );
    let reloaded = open().cameras().next().unwrap();
    assert_eq!(
        serde_json::to_value(reloaded).unwrap()["streams"]["node_id"],
        u64::MAX.to_string()
    );
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn live_view_plays_the_main_stream_that_the_supervisor_knows() {
    let (tx, rx) = mpsc::channel();
    let mut registry = Registry::open(None, false, LIMITS, move |d| tx.send(d).unwrap()).unwrap();
    let camera = registry.add(Owner::Local, input(), None).unwrap();
    let id = camera.id();
    let main = rx.recv().unwrap().swap_remove(0);
    assert!(main.address.ends_with("/main"));
    assert_eq!(registry.live_stream(id).unwrap(), Some(main.stream_id));
    let disabled = Input {
        enabled: false,
        ..input()
    };
    registry.update(Owner::Local, id, disabled, None).unwrap();
    assert_eq!(registry.live_stream(id).unwrap(), None);
    let matter = Input {
        source: Source::Matter { node_id: 42 },
        ..input()
    };
    registry.update(Owner::Local, id, matter, None).unwrap();
    assert_eq!(registry.live_stream(id).unwrap(), None);
    assert!(matches!(registry.live_stream("none"), Err(Error::Missing)));
}
