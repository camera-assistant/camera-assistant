# Camera Assistant

Camera Assistant (a working title) is a local recorder for the cameras in your home. It takes care of everything that touches video: live view, recording, object detection and playback.

It is built to work with [Home Assistant](https://www.home-assistant.io/) first, and it can also run on its own.

This repository holds the server, written in Rust.

## Status

The project has just started. There is nothing to install yet.

The plan and the open tasks are in the [backlog](https://github.com/camera-assistant/backlog).

## Layout

| Path | What it holds |
|---|---|
| `crates/ca-server/` | The server binary, today the media daemon. |
| `crates/ca-registry/` | Camera registry skeleton. |
| `crates/ca-recorder/` | Recording and playback skeleton. |
| `crates/ca-storage/` | Storage location skeleton. |
| `crates/ca-<part>/` | The library crates: the media crates, such as `ca-core`, `ca-rtsp` and `ca-mux`, and one crate per part of the [architecture](https://github.com/camera-assistant/backlog/blob/main/docs/architecture.md), added by later plans. |
| `fuzz/` | The fuzz targets of the media crates. |
| `modules/` | The open detection modules, one binary each. |
| `conformance/` | The conformance kit that every detection module must pass. |
| `models/` | The manifest of every model, with its licence and checksum. |
| `tests/rtsp/` | [Looped RTSP sample cameras](tests/rtsp/README.md) for development and CI. |

## Media layer

The server's media layer is built on the code of [rocko](https://github.com/edenhaus/rocko). [docs/media-daemon.md](docs/media-daemon.md) describes the media daemon that its crates make up and how to try it.

The control API runs only on the private Unix socket. Enable the separate [public API](docs/public-api.md) with `--api-listen 127.0.0.1:18557` or `CA_API_LISTEN`. With a writable `--data-dir`, open `http://127.0.0.1:18557/setup` on the server to create the first administrator. The health probe and WebSocket greeting remain public. See the [WebSocket reference and example session](docs/api-reference.md).

Send SIGTERM or SIGINT to the main process for a graceful shutdown. Allow at least 15 seconds before the container runtime forces a stop. Main gives core services up to 6 seconds and the media supervisor up to 8 seconds within a shared 12-second deadline. It reserves additional time to collect forced exits and orphaned workers. See the [recovery tests and small-host measurement procedure](docs/process-recovery.md).

`serve` runs a synchronous main process with no listeners. It starts the sandboxed media supervisor and a separate core services runtime. Each sends a heartbeat every second. After ten seconds of silence, main kills the silent child and restarts it with backoff. A restart uses the settings read at launch. Stop and start the server to change them. Main stops core services first, then the supervisor and its workers. On root launches only main retains root for privileged restarts.

## Persistent settings

Point `ca-server serve` at an existing private directory with `--data-dir PATH`,
`CA_DATA_DIR` or the launch TOML's `data_dir`. Use mode `0700` and make the
directory writable by its owner, either the launching user or, for a root
launch, the configured service user. Mount a writable volume at `/data` in the
container. Without a data directory, the server keeps its existing stateless
behavior.

Core services initialize two files when a data directory is configured. `config.json`
holds a `schema_version` and a `settings` object. The server upgrades older
versions in order and refuses to start on a newer version. The launch TOML
remains separate. `secrets.json` is **unencrypted** and requires mode `0600`.
Protect backups of the directory accordingly. Each file is flushed and
atomically replaced independently.

## Camera registry

Core loads camera records from the persistent settings and keeps each camera’s
username and password together in the secrets file. On a root launch with a
root-owned data directory, the registry loads existing cameras read-only. To
allow edits, make the service account the owner of the directory and its files
and restart the server.

An enabled RTSP camera with recording set to events or continuous requests
its main stream and, if selected, its substream. Both share one worker and one
credential pair. Source changes replace that camera’s worker group.
Recording changes keep active viewers connected. Reconnecting
without edits preserves the group and its pre-roll. Recording off, disabled
cameras and Matter records create no RTSP demand.

The registry currently exposes edits and change events to core services.
Client-facing camera commands follow in the API framework step.

## Build

Open the repository in VS Code and run **Dev Containers: Reopen in Container**. The Linux container runs `mise install --locked` on creation to install the pinned tools and Git hooks. The first setup can take several minutes.

To build outside the container, you need Linux and [mise](https://mise.jdx.dev/). `mise install` installs the pinned tools, and Rust in the version pinned in `rust-toolchain.toml`.

```sh
cargo fmt --all --check
cargo clippy --workspace --exclude ca-fuzz --all-targets --all-features --locked -- -D warnings
mise run test-musl
cargo build --release --locked --bin ca-server --target "$(uname -m)-unknown-linux-musl"
```

Run `target/$(uname -m)-unknown-linux-musl/release/ca-server` on x86-64 or AArch64 Linux. The supervisor grants Landlock execute permission only to its own binary, so workers need the static musl build. A dynamically linked GNU build also needs permission to execute its loader. [AGENTS.md](AGENTS.md) lists the other checks.

## License

Apache License 2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
