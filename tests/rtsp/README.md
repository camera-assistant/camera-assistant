# RTSP sample cameras

On Linux, run these commands from the repository root.

```sh
mise install --locked
mise run rtsp-samples
```

Open a URL below with an RTSP client. The script starts MediaMTX and loops
each file in real time with FFmpeg stream copy. Press Ctrl+C to stop them.
The [MediaMTX configuration](../../crates/ca-testing/mediamtx.yml) uses
loopback only. Leave TCP ports 8554 and 9997 and UDP ports 8000 and 8001 free.

| File | URL | Video | Audio | Duration |
|---|---|---|---|---|
| `aac.mkv` | `rtsp://127.0.0.1:8554/aac` | H.264 | AAC | 3 s |
| `opus.mkv` | `rtsp://127.0.0.1:8554/opus` | H.265, all keyframes | Opus | 3 s |
| `pcmu.mkv` | `rtsp://127.0.0.1:8554/pcmu` | H.264 | G.711 μ-law | 3 s |
| `long-gop.mkv` | `rtsp://127.0.0.1:8554/long-gop` | H.264, one keyframe every 10 s | None | 10 s |
| `resize.mpegts` | `rtsp://127.0.0.1:8554/resize` | H.264, alternates 160×96 and 320×192 every 2 s | None | 4 s |

Run `mise run rtsp-samples --check --source` to repeat CI. The `--check` option starts the
publishers, decodes each RTSP stream over TCP with ffprobe, checks the tracks,
keyframe spacing and resolution switches, then stops the processes. A viewer
joining the long-GOP stream can wait up to ten seconds for the first picture.

The `--source` option runs the [RTSP source observer](../../crates/ca-rtsp/examples/observe.rs)
over both TCP and UDP for every sample. It checks the frames published by
`ca-rtsp`, including audio, the long GOP and repeated in-band SPS changes.
Either option also works alone. See the [camera notes](../../docs/camera-notes.md)
for results and how to test an authorized device.

## Making the recordings

All five files are synthetic and licensed under [Apache-2.0](../../LICENSE).
Run `bash tests/rtsp/generate.sh` to replace them. Stop the publishers first.
The [generator](generate.sh) uses the pinned LGPL build of FFmpeg, OpenH264
for H.264 and Kvazaar for H.265. The source is FFmpeg's `testsrc2` at 5 fps
and 160×96 unless noted above. Audio is a mono 440 Hz sine wave encoded with
the native AAC encoder or libopus at 48 kHz, or resampled to 8 kHz for PCMU.

The long-GOP file contains 50 frames starting with one keyframe. The resize
file joins two separately encoded MP4 clips into one MPEG transport stream
with in-band parameter sets so a single RTSP session sees both sizes.

For fault injection see the [fake RTSP camera](../../crates/ca-testing/src/fake_camera.rs).
The [interop suite](../../crates/ca-server/tests/interop.rs) exercises the daemon
with live synthetic publishers.
