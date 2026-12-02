# Instructions for coding agents

Read this before you change anything in this repository.

## What this repository is

The server of Camera Assistant (a working title): a local recorder for the cameras in a home, written in Rust. It also holds the open detection modules and the conformance kit that every detection module must pass.

Read the [architecture](https://github.com/camera-assistant/backlog/blob/main/docs/architecture.md) first. It names the parts of the server and how they fit together.

The media crates come from [rocko](https://github.com/edenhaus/rocko), a media daemon for cameras: `crates/rocko-*`, the daemon's binary in `crates/rocko` and the fuzz targets in `fuzz/`. They carry rocko's names for the time being. A later step of the server foundation plan gives them the `ca-` prefix. [docs/media-daemon.md](docs/media-daemon.md) describes the daemon.

## Plans

The plans live in the backlog repository, in [`docs/plans/`](https://github.com/camera-assistant/backlog/tree/main/docs/plans). Each issue belongs to a step of a plan. Read the plan step of your issue before you write code.

## Build, test and check

The media crates build and test on Linux only. Work on Linux or in a Linux container.

mise is the only tool to install by hand. `mise install` fetches the pinned tools (Rust from `rust-toolchain.toml`, the rest from `mise.toml`, each download checked against `mise.lock`) and installs the git hooks. After you change `[tools]`, run `mise lock` and commit both files.

CI (`.github/workflows/ci.yml`) runs exactly these commands. Run them before you open a pull request; all of them must pass.

```sh
cargo fmt --all --check
cargo clippy --workspace --exclude rocko-fuzz --all-targets --all-features --locked -- -D warnings
mise run test-musl
cargo test --workspace --all-features --locked --doc --target "$(uname -m)-unknown-linux-musl"
cargo build --release --locked --bin rocko --bin ca-server
```

- Clippy skips the fuzz crate, which is not under the workspace lints.
- The tests run with nextest (`scripts/nextest.sh`) on the static musl target, which zig compiles and links (`.cargo/config.toml`). The media daemon ships as a static musl binary, and some sandbox tests run only there. `mise run test` runs the same tests on the host's glibc target.
- CI builds the binaries for `x86_64-unknown-linux-gnu` and `aarch64-unknown-linux-gnu`, each on a native runner.

The other checks are prek hooks in `.pre-commit-config.yaml`. They run on `git commit` (only when matching files changed), and `mise run check` runs all of them on all files: rustdoc, cargo-hack, cargo-shear, cargo-deny, the fuzz crate's `cargo check`, the crate layering, the licence lists, the API schema, codespell, actionlint, zizmor and file hygiene. Add a new check there.

These hooks and the other gates of the media crates are not in CI yet: 100 % line coverage, mutation tests, fuzzing, and the interop, TURN, browser, load and soak tests. Run the ones your change touches yourself:

| Command | What it does |
|---|---|
| `mise run check` | every hook on all files |
| `prek run <hook-id>` | one hook, such as `prek run cargo-clippy` |
| `mise run test` | the tests and the doctests on the host's glibc target |
| `mise run coverage` | the 100 % line-coverage gate on the musl target |
| `mise run mutants [base]` | `cargo mutants` on the lines changed against a base ref (default `origin/main`) |
| `mise run fuzz <target> [secs]` | one fuzz target on the date-pinned nightly (needs `cargo install cargo-fuzz --locked`) |
| `mise run interop` | the daemon against MediaMTX, ffmpeg and Prometheus (pinned in `mise.toml`) |
| `mise run turn-e2e` | the TURN client against a real coturn in Docker |
| `mise run browser [engine] [play] [case]` | a real browser plays a stream through a release daemon |
| `mise run load` / `mise run soak` | the load generator and the soak against a release daemon |
| `mise run bench` | the microbenchmarks of the media path; a report, not a gate |
| `mise run release-build [x86_64\|aarch64]` | the daemon's static musl release binary |
| `mise run image` | the daemon's release image from that binary (`Dockerfile`) |
| `mise run audit` | RustSec advisories (needs the network) |

`mise tasks` lists the rest.

## Layout

| Path | What it holds |
|---|---|
| `crates/ca-server/` | The server binary: configuration, startup, supervision of the parts. |
| `crates/ca-<name>/` | The library crates that Camera Assistant adds, named after the parts of the architecture, such as `ca-recorder`. Later plans add them. |
| `crates/rocko/` | The media daemon's binary. It only parses the command line and hands over to `rocko-supervisor` or `rocko-worker`. |
| `crates/rocko-<name>/` | The media crates, such as `rocko-core`, `rocko-rtsp` and `rocko-mux`. They become `ca-core`, `ca-rtsp`, `ca-mux` and so on. |
| `fuzz/` | The fuzz targets (`rocko-fuzz`): a workspace member outside `default-members`, built for fuzzing by `cargo fuzz build`. |
| `modules/ca-detect-<target>/` | One binary per open detection module. |
| `conformance/` | The conformance kit: reference cases and the runner. |
| `models/` | The model manifest: source, licence and sha256 of every model. |
| `docs/` | The description of the media daemon. |
| `scripts/`, `tests/browser/` | The scripts behind the mise tasks and hooks, and the browser test. |

The workspace includes `crates/*` and `modules/*` by glob, so a new crate there needs no change to the root `Cargo.toml`. Every folder in `crates/` and `modules/` must hold a `Cargo.toml`.

Dependencies between crates only point downward; `rocko-core` knows nothing about RTSP, WebRTC, HTTP or processes. The allowed edges, and the crates that may use a restricted external crate, are listed in `.cargo/layering.toml` and checked by a hook. A new edge means editing that file in the same pull request. `cargo shear` fails on a declared dependency that nothing uses, so never add a dependency ahead of the code that uses it.

## Conventions

- **Workspace settings.** A crate inherits the shared package fields. Every dependency is declared once in `[workspace.dependencies]` of the root `Cargo.toml` with `default-features = false` and a comment that says why it exists, and a crate uses it with `dep = { workspace = true }`.
- **No `unsafe`.** `unsafe_code` is forbidden in every crate, except a crate that wraps a C library. Such a crate is named `*-sys` or is a detection module, sets its own lints, and says in its README why it needs `unsafe`.
- **Warnings fail CI.** Fix the cause.
- **Tests come with the change**, next to the code they test. A bug fix comes with a test that fails without the fix.
- **Error handling and logging.** The media crates use `thiserror` for typed errors in libraries, `anyhow` only in a binary's `main`, and `tracing` for logs. They log every state change and decision with its reason and structured fields, nothing per packet above `trace`, and never through `println!` or `eprintln!`.
- **No secrets in logs.** Log lines, errors and API answers never contain camera passwords, tokens or stream addresses with credentials in them. In the media crates, secrets are newtypes that redact in `Debug` and `Display`.
- **Dependency licences.** A new external dependency must be under Apache-2.0, MIT, BSD-2-Clause, BSD-3-Clause, ISC, Zlib or Unicode-3.0, and come from crates.io. MPL-2.0 is allowed for a dependency that is used unmodified. The one git dependency is Retina, the RTSP client, pinned to a commit. `cargo deny` checks this against `.cargo/deny.toml`. Crates of this workspace depend on each other by path. Models must be Apache-2.0 or MIT and have an entry in `models/models.toml`. FFmpeg is only used as an LGPL build. Closed vendor runtimes never enter this repository.

### Two levels of gates

The media crates keep rocko's strict gate. The crates that Camera Assistant adds and the detection modules keep a lighter one.

**The lighter gate:** format, lint with warnings as errors, and tests. Such a crate writes its own `[lints]` table with `unsafe_code = "forbid"` (unless it wraps a C library) and does not take the workspace lints. The `disallowed-methods` in `clippy.toml` are the media crates' design rules, so it allows `clippy::disallowed_methods` there, as `crates/ca-server/Cargo.toml` does.

**The strict gate of the media crates:**

- Lints live in the root `Cargo.toml` (`[workspace.lints]`) and `clippy.toml`, and every media crate opts in with `[lints] workspace = true`. Do not relax them per crate. Suppress a lint only with `#[expect(lint, reason = "...")]`; `#[allow]` on an item is itself a lint error, because an `expect` fails once the lint no longer fires.
- Test modules relax the production-only lints with one inner attribute as the first line of `mod tests` (or of an integration test file): `#![allow(clippy::arithmetic_side_effects, clippy::missing_docs_in_private_items, reason = "test code")]`. Unwrap, expect, panic, indexing and printing are already allowed in tests by `clippy.toml`.
- No `unwrap`, `expect`, `panic`, `unreachable`, indexing or unchecked arithmetic outside tests. Parsers use `get()` and `split_at_checked()`; arithmetic is explicitly `checked_`, `wrapping_` or `saturating_`. `assert!` in production code is a panic: use `debug_assert!` or return an error.
- `clippy.toml` enforces design rules: tasks are spawned through `rocko_core::task::spawn_named` (never `tokio::spawn`), time comes from the injected clock (never `Instant::now`), configuration is read once in the binary (never `std::env::var`), and only the supervisor spawns processes. The one implementation of each carries a scoped `expect`.
- Every item has rustdoc, private ones included: what it is for and the invariants it keeps. Every crate root states its purpose, the process it runs in, what it must not depend on, and the standards it implements.
- Protocol code cites the specification and section it implements, spec-derived constants cite their clause, and tests carry the clause in their name. A knowing deviation is tagged `SPEC-DEVIATION` with its reason. Behaviour of clients, browsers and third-party software is cited as observed behaviour, with a version and a date.
- No untested code: every behaviour, error paths included, has a test that asserts it. The code is held to 100 % line coverage on each architecture (`mise run coverage`) and to `cargo mutants` on the changed lines (`mise run mutants`); an equivalent mutant is excluded in `.cargo/mutants.toml` with its reason. Fakes for a crate's own types live behind its `test-util` feature; `rocko-testing` is a dev-dependency of everything except `rocko-core`.
- An API change flows from the Rust DTOs to the committed JSON Schema bundle in one commit: `cargo run -p rocko-api-types --features schema --example schema > crates/rocko-api-types/schema/api.json`. The `api-schema` hook fails on a stale bundle.

## Gotchas

- Linux is the only platform: the media daemon targets static musl binaries (x86-64-v2, and ARMv8.0 on aarch64). Test and measure on Linux, never elsewhere. The musl builds and tests (`test-musl`, `coverage`, `release-build`) run on Linux only.
- `panic = "abort"` in every profile: `catch_unwind` does not work, and a panic ends the process. Cargo ignores the setting for the test profile, so a test that needs abort semantics must run a release-profile binary in a subprocess.
- The workspace version stays `0.0.0-dev`, so a build from source says it is not a release. Do not bump it.

## What not to do

- No changes outside the scope of your issue.
- No hand edits to generated files. `Cargo.lock` changes only through cargo, and is committed with the change that causes it.
- No disabled lints, ignored tests or `#[allow(...)]` to make CI pass.
- No secrets, real camera addresses or real credentials in code, tests or fixtures.

## When to stop and ask

Stop and ask before you go on when:

- the plan does not answer a design question you run into;
- your change touches the API schema.

## Pull requests

- One issue per pull request, and keep it small.
- Link the issue with its full address, such as `Closes https://github.com/camera-assistant/backlog/issues/<n>`, and name the plan step.
- The person who opens the pull request has read and run the change, and answers for it.

The full contribution rules are in [CONTRIBUTING.md](https://github.com/camera-assistant/.github/blob/main/CONTRIBUTING.md).
