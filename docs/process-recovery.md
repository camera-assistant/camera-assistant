# Process recovery and small-host measurements

[Server foundation step 2](https://github.com/camera-assistant/backlog/blob/main/docs/plans/server-foundation.md#steps)
tracks the hardware results in [issue 183](https://github.com/camera-assistant/backlog/issues/183).
The Home Assistant Green and Raspberry Pi runs are pending.

## Local recovery matrix

On 2026-12-29 the Linux x86-64 development container (kernel
`7.2.11-300.fc45.x86_64`, AMD Ryzen 9 7950X3D) ran the static musl tests
against the server from `6a942ab`, with the early-exit test extended to
cover a nonzero exit. From the repository root after `mise install --locked`,
run `NEXTEST_TEST_THREADS=6 mise run test-musl`. The suite ran 3,379 tests
successfully and skipped 39. The following cases all ran.

| Fault | Observed outcome | Test or source |
| --- | --- | --- |
| Worker exits before readiness, with status 0 or 1 | The stream enters restarting and both crash and restart counters advance | `camera_exit_before_ready_updates_connection_and_process_health` |
| Source fails, worker crashes or goes silent | A source failure spares its sibling. A worker restart affects only that camera. Silence triggers termination after ten seconds | [Supervisor integration tests](../crates/ca-server/tests/supervisor.rs), `a_worker_that_sends_nothing_for_ten_seconds_is_killed_and_restarted` |
| Core or supervisor killed or suspended | Main replaces just the affected child and stops core first on shutdown | [Process tree tests](../crates/ca-server/tests/tree.rs) |
| Core or supervisor runtime blocked while process stays alive | Only the stalled runtime restarts | `only_the_stalled_runtime_restarts` |
| Core crashes during recording | Camera stays up and a subsequent recording uses the retained ring | `core_crash_retains_the_camera_and_recovers_recording_from_its_ring` |
| Supervisor stops scheduling during recording | Recording fragments still arrive in core | `recording_fragments_bypass_a_stopped_supervisor` |
| Supervisor restarts | Replayed definitions and demand restore service | `supervisor_restart_accepts_replayed_sources_and_demand` |
| Helper crashes, hangs or loses its parent | Healthy sibling survives a restart. Helpers exit with core | [Helper tests](../crates/ca-supervisor/src/helpers.rs) |
| Both children frozen during shutdown or supervisor killed with workers | Main bounds shutdown and reaps adopted workers | [Process tree tests](../crates/ca-server/tests/tree.rs) |
| Landlock absent, TCP restrictions unsupported, installation denied, seccomp filter refused or scheduling change denied | The affected protection is reported as unavailable and remaining protections can apply | [Linux sandbox tests](../crates/ca-sandbox/src/linux.rs) and [seccomp tests](../crates/ca-sandbox/src/seccomp.rs) |

The sandbox tests exercise capability probes and injected failures on one
kernel. Testing physical hosts with different kernel configurations remains
a separate check.

## Reproduce the measurements

Use a Linux shell on each device with Python 3, a writable private temporary
directory under `/tmp` and access to the daemon's process entries under
`/proc`. Record the board model, RAM, kernel, commit and any competing
workloads. Build before starting the experiment. A static AArch64 binary
built on a separate machine can also be copied to the device.

```sh
cargo build --release --locked --bin ca-server --target "$(uname -m)-unknown-linux-musl"
mise run rtsp-samples
```

Leave the [loopback publishers](../tests/rtsp/README.md) running. In another
terminal on the same host, with no server configuration overrides, run

```sh
binary="target/$(uname -m)-unknown-linux-musl/release/ca-server"
python3 scripts/measure-camera.py "$binary" > camera.csv
```

Stop the publishers after the script exits. Keep stderr on the terminal.
Redirecting worker logs to a regular file changes its file-size sandbox limit.
For a short setup check add `--seconds 30 --interval 5` before the redirect.

The script starts a fresh daemon for each three-hour run. It preloads two
distinct RTSP connections for camera `front`. Main uses the H.264/AAC sample
and sub uses H.264/PCMU. Both are synthetic 160×96 video at 5 fps. These
measure the cost of two connections at a repeatable load. They cannot
predict the cost of a particular high-resolution camera. No viewers or
recordings run. The first run disables pre-roll. The second enables ten
seconds on main alone.

Each minute the script checks video progress, worker sharing, process
identity and ring use. Discard incomplete runs. CPU is the change in user
and system ticks divided by elapsed time, with 100% equal to one logical
CPU. Memory is sampled in bytes from `smaps_rollup`. When access is
restricted, `stat` supplies approximate RSS and PSS is blank. Ring bytes
are already reflected in process memory. The publishers and polling CLI
are outside the two measured processes but compete for host resources.

Attach both CSVs to the issue. For each device, role and pre-roll setting,
report mean CPU and median and peak RSS over the final hour
(`elapsed_s > 7200`), plus PSS where available. Include the memory source
and any interruptions. The local short run only verifies the procedure.
