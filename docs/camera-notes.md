# RTSP camera notes

[RTSP ingest and the ring, step 2](https://github.com/camera-assistant/backlog/blob/main/docs/plans/rtsp-ingest-and-ring.md#steps)
tracks compatibility in [issue 37](https://github.com/camera-assistant/backlog/issues/37).
Initial observations used `fe5d862` on 2026-12-30.
The follow-up checks used the observer at `be58348`.

Video and keyframe gaps include the wait before the first matching frame
and the time after the last one. Spacing in frames counts only intervals
between successive keyframes.

## Real cameras

### A · Reolink Video Doorbell WiFi

The device reported firmware `v3.0.0.6460_2605211897` and hardware revision
`DB_566128M5MP_W`. Read-only encoder queries returned these settings and
supported GOP ranges. No camera settings were changed.

| Stream | H.264 profile | Resolution | Configured fps | Bitrate (kbps) | GOP setting (range) | Observed IDR spacing |
|---|---|---|---:|---:|---|---|
| Main | High | 2560×1920 | 20 | 4,096 | 2 (1–2) | 40 frames, about 2 s |
| Sub | High | 640×480 | 10 | 256 | 4 (1–4) | 40 frames, about 4 s |

Both streams expose a configurable keyframe interval. The measured spacing
matches the configured GOP values in seconds at the configured frame rates.
Neither range reaches 60 seconds. The device advertised RTSP and HTTPS
separately, with no explicit RTSPS capability or port. Secure RTSP playback
remains unverified on this device. The queried controls did not advertise
periodic intra refresh or an SPS/PPS repetition policy.

**Main stream.** The observer at `be58348` received 2560×1920 H.264 video
and AAC-LC audio directly over both transports. A separate TCP client
decoded a frame at the same resolution. Each row covers one session.

| Transport | Seconds | Video / audio frames | IDRs | Largest complete GOP (bytes) | Unfinished GOP (bytes) | Longest video gap (ms) | Longest IDR gap (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| TCP | 180 | 3,584 / 2,798 | 90 | 1,085,376 | 696,346 | 893 | 2,266 |
| UDP | 30 | 600 / 469 | 15 | 1,069,131 | 1,045,388 | 234 | 2,095 |

Both sessions delivered about 20 fps with 40 frames between IDRs (about
2 seconds). Neither reached the 5-second stall limit. The 180-second TCP
run stayed below the proposed 60-second keyframe timeout. The UDP run
was shorter than that timeout. All observed video groups stayed below
8 MiB. Neither run showed an SPS or PPS change, recovery-only picture,
keyframe flag disagreement or playback error. No bridge was needed.

**Substream over TCP.** The saved
host was unreachable. With the corrected host and the same credentials, port
and path, TCP authentication succeeded. The 180-second observation received
370 H.264 frames at 640×480 and 188 AAC-LC frames.

The first TCP run reported 78.933 seconds without video and 120.711 seconds
without an IDR. **These figures cannot establish a live stall.** The original
observer kept timing silence after a source exit. Stopping a loopback server
4 seconds into a 12-second test produced an 8-second gap and a successful
exit. The observer now reports a premature session end as an error. The
first run did not record whether the source exited early.

The 10 IDRs in that run were spaced 40 frames apart. The largest complete
video GOP was 134,326 bytes. No SPS or PPS changes, recovery-only pictures
or keyframe flag disagreements were observed.

A diagnostic build tracked source completion, packet arrival and frame
delivery for another 180 seconds over TCP. Video began 2.150 seconds into
the window. The source delivered 1,780 video frames, 45 keyframes and
2,779 audio frames. It reported no RTP loss or reordering and stayed active
until cancellation. A separate FFmpeg TCP session received video and audio
for a 110-second observation. Neither client showed a gap over one second
after startup. No host suspension was detected. The original interruption
remains unexplained and gives no basis for changing the 60-second limit or
adding a bridge.

**Substream over UDP.** The initial attempt returned `source_timeout`. That code
alone cannot distinguish a control request timeout from a 10-second wait
for the first RTP packet after PLAY. Two 30-second diagnostic runs on the
same substream and network completed without TCP media fallback.

| Run | PLAY to first RTP | RTP / RTCP datagrams before filtering | Rejected | Video / audio frames | IDRs |
|---|---:|---:|---:|---:|---:|
| 1 | 195 ms | 1,306 / 14 | 0 | 300 / 468 | 8 |
| 2 | 850 ms | 1,301 / 14 | 0 | 300 / 469 | 8 |

Both runs completed DESCRIBE, SETUP for both tracks and PLAY. The camera
supplied server ports for both tracks and the expected source address.
All four initial UDP sends succeeded in each run. The receiver observed
no sequence loss, reordering or duplicates. An independent UDP-only FFmpeg
run received 701 demuxed packets in 30 seconds. These results rule out a
persistent block during testing. The original timeout remains unexplained.

### B · Separate RTSP endpoint

The server identifies itself as EvoStream. The manufacturer, model,
firmware, configurable keyframe interval and RTSPS support remain unknown. The two endpoints have different hosts. Whether they
serve the same physical camera is unverified. The following results apply
only to B's main stream and its own substream. Both delivered H.264 and
AAC-LC directly. Each row is one independent session.
The main stream was 1920×1080 and the direct substream was 1024×576.
The substream rows cover only the direct camera feed. The contributor uses
a separate Frigate relay for the low-quality stream. Both test containers
resolved the relay host but timed out connecting to its RTSP port. Playback
through the relay remains unverified.

| Role | Transport | Seconds | Video / audio frames | IDRs | Frames per GOP | Largest video GOP (bytes) | Longest video gap (ms) | Longest IDR gap (ms) |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| Main | TCP | 180 | 5,474 / 8,436 | 36 | 152 | 544,532 | 134 | 5,020 |
| Main | UDP | 30 | 914 / 1,408 | 6 | 152 | 526,076 | 116 | 5,002 |
| Sub | TCP | 180 | 2,774 / 8,436 | 36 | 77 | 759,807 | 161 | 5,018 |
| Sub | UDP | 30 | 461 / 1,408 | 6 | 77 | 457,127 | 131 | 5,016 |

Endpoint B needed no bridge for direct playback. All four runs stayed below the 5-second video
stall limit and 8 MiB video GOP threshold. The longest wait between IDRs
was 5.020 seconds. The TCP windows exceeded the proposed 60-second timeout
without triggering that condition. The UDP windows were shorter than the
timeout. No run showed an SPS or PPS change, a recovery-only picture or a
keyframe flag disagreement. Cameras that change PPS or use periodic intra
refresh still need testing.

## Step 3 · Session and clock checks

On 2026-12-30 we checked the SDP and RTCP reports for the four direct
streams above for [issue 38](https://github.com/camera-assistant/backlog/issues/38).
Each SDP advertised one video and one audio track. Selecting the first
track **of each kind** matched the video size and audio codec previously
received by the RTSP source, including when audio came first.

| Endpoint | SDP order | H.264 main / sub | Audio | Authentication |
|---|---|---|---|---|
| A | Video, audio | 2560×1920 / 640×480 | AAC | Digest |
| B | Audio, video | 1920×1080 / 1024×576 | AAC | None required |

For each endpoint we opened both streams together for 35 seconds. After a
5-second warm-up we compared the minimum local arrival time minus sender
NTP time over the same 30 seconds on each stream. These are independent
measurements by track kind, before the worker's fit and rejection rules.

| Endpoint | Kind | Main / sub reports | Absolute difference between minima |
|---|---|---|---:|
| A | Video | 5 / 4 | 2.374 ms |
| A | Audio | 5 / 5 | 0.870 ms |
| B | Video | 2 / 1 | 40.827 ms |
| B | Audio | 3 / 3 | 0.108 ms |

All four differences were within 100 ms. Only one substream video report
arrived on B in this window, so repeat the measurement before drawing
conclusions about long-term agreement. Reports cannot reveal delays before
the sender timestamps the media.

The worker compares the minimum across accepted reports on each active
RTSP connection, using a 30-second window. When the spread is at most
100 ms it uses the earliest of the connections’ applied offsets. Each
offset drops immediately and rises by at most 5 ms per accepted report.
Expiring a minimum alone does not advance capture times while the streams
remain synchronized. A track keeps its fit until reset, even when only
the other track reports during the comparison window.

One detail differs from the original plan. With multiple connections,
a stream without recent reports uses arrival timing on its own. A healthy
peer keeps using its reports through the outage. This preserves its A/V
timing, though alignment between streams is then unknown. If fresh
connections disagree by more than 100 ms, they all use arrival timing.
They resume sharing at or below 100 ms. A spread near the threshold can
therefore switch modes repeatedly. Check `tracks[].sync` for `arrival`
or `sender_reports`.

The camera keeps one server wall-clock anchor across reconnects. The
worker samples it once per second and resets it on a step of at least
5 seconds or after three consecutive errors over 1 second in the same
direction. Recordings report a zero-duration `clock_adjustment` gap when
video crosses the change, including during pre-roll. Media duration stays
on the monotonic timeline. The worker retains corrections while a ring can
replay an earlier keyframe or a recording can still cross them, even if
the GOP outlasts the configured window.

The recording API reports the first 256 gaps individually. Both missing
media and clock corrections count toward that limit and `closed.gaps`.
A nonzero count alone does not establish footage loss. Check the reason
even for equal endpoints. The event carries neither the size nor the
direction of a correction, so consumers cannot reconstruct wall time
from these events alone.

If frames keep arriving but recording ends with `source_not_live`, check
whether a usable keyframe arrived before the start timeout. A camera
sending only recovery points cannot start a recording. In the observer
output compare `frames`, `keys` and `recovery_only` over the same window.

## Sample results

On 2026-12-30, on x86-64 Linux with MediaMTX 1.21.4 and FFmpeg 9.0.2,
all five [sample publishers](../tests/rtsp/README.md) passed over TCP and UDP.
Run `mise run rtsp-samples --check --source` from the repository root after
`mise install --locked`. FFprobe decodes the publisher independently over TCP.
The table comes from the Rust source's frame subscriptions. Each pair gives
TCP then UDP. Windows lasted 9 seconds, or 23 seconds for the long GOP.

| Sample | Video / audio | Video frames | Audio frames | Frames per GOP | Largest video GOP (bytes) | Longest video gap (ms) | Longest key gap (ms) |
|---|---|---:|---:|---:|---:|---:|---:|
| aac | H.264 / AAC-LC | 45 / 45 | 424 / 410 | 5 | 14,855 | 221 / 221 | 1,021 / 1,021 |
| opus | H.265 / Opus | 45 / 45 | 450 / 440 | 1 | 3,474 | 234 / 234 | 234 / 234 |
| pcmu | H.264 / G.711 μ-law | 45 / 45 | 423 / 414 | 5 | 14,855 | 230 / 230 | 1,000 / 1,000 |
| long-gop | H.264 / none | 115 / 115 | 0 / 0 | 50 | 150,717 | 240 / 241 | 10,000 / 10,000 |
| resize | H.264 / none | 45 / 45 | 0 / 0 | 5 | 28,139 | 241 / 242 | 1,041 / 1,042 |

Both resize sessions carried four SPS changes between 160×96 and 320×192.
The PPS stayed constant. Every sample's source flags agreed with IDR/IRAP inspection.
The baseline source also flagged recovery-only pictures as keyframes.
Under decision 12, the H.264 and H.265 assemblers now require an IDR or
joinable IRAP picture respectively.

The [RTSPS suite](../crates/ca-rtsp/tests/rtsps.rs) passed with a simulated
camera, including pinned playback, wrong-pin rejection and rejection of an
untrusted self-signed certificate. The sample server has TLS off. No sample
needed an FFmpeg bridge. FFmpeg supplied the test input. The evidence leaves
the 60-second policy and the need for a bridge on real devices open.

## Additional loopback checks

These separate experiments used the same MediaMTX and LGPL FFmpeg versions
as the samples above, with OpenH264 video at 160×96. Each ran over TCP and
UDP. They exercise the source without changing a contributor's camera.

- **Changing PPS.** Alternate two 2-second Main profile clips encoded with
  CAVLC and CABAC at 5 fps, with an IDR every five frames. Join the MP4s
  into MPEG-TS and loop with stream copy as for the resize sample. Each
  12-second session delivered 60 frames, 12 IDRs and five PPS changes.
  The SPS and resolution stayed constant.
- **Long GOP.** Loop a 62-second clip at 5 fps with a 310-frame GOP. Each
  128-second run delivered 640 frames and two IDRs. The longest video
  gap was 241 ms and the complete GOP held 940,655 bytes. The longest
  stretch without an IDR was 61,999 ms, exceeding the proposed 60-second
  threshold despite continuous video. This maximum includes the start
  and end of the observation window, so it cannot tell us the exact time
  between the two IDRs. The observer only measures gaps. This test neither
  enforced the proposed 60-second limit nor exercised the reconnect policy.
- **Recovery points.** Encode 12 seconds of Annex B video at 5 fps with
  a 30-frame GOP. Insert a recovery-point SEI with a recovery count of four
  before every fifth non-IDR slice (NAL type 1). Count across both GOPs.
  The bytes including the start code are `00 00 00 01 06 06 02 2c 40 80`.
  When remuxing to Matroska, use
  `-bsf:v 'setts=pts=N/(5*TB):dts=N/(5*TB):duration=1/(5*TB)'` with stream
  copy. FFprobe confirmed 60 packet timestamps spaced 200 ms apart.
  Publish the loop to MediaMTX over TCP. About one second later start
  two readers on the same path, one over TCP and one over UDP. Each
  16-second session received 80 frames with two IDRs 30 frames apart
  and 15 recovery-only pictures. Counts depend on when observation
  starts. The baseline observer reported 15 keyframe flag disagreements.
  After the step 3 keyframe change, TCP and UDP each delivered two IDRs
  and 15 recovery-only pictures with zero disagreements. This checks signaling only.
  Actual periodic intra refresh still needs testing on a camera that uses it.

### Replay the recovery-point clip

From the repository root on Linux, run `mise install --locked` and leave the
[sample ports](../tests/rtsp/README.md) free. This Bash block uses Python 3
and the [sample harness](../tests/rtsp/serve.py) to create a temporary clip,
start MediaMTX and wait up to 15 seconds for the published path to be ready.
MediaMTX logs go to stderr so startup errors stay visible and stdout holds
only the two labeled reports. The one-second offset after readiness sets
the approximate join time.

```bash
mise exec -- python3 -B - <<'PY'
import itertools, re, signal, socket, subprocess, sys, tempfile, time
from contextlib import ExitStack
from pathlib import Path

sys.path.insert(0, "tests/rtsp")
from serve import BIN, CONFIG, build_observer, stop, url, wait_ready

signal.signal(signal.SIGTERM, signal.default_int_handler)
observer = build_observer()
ffmpeg = [BIN / "ffmpeg", "-nostdin", "-v", "error"]
with tempfile.TemporaryDirectory() as tmp, ExitStack() as stack:
    clip = Path(tmp) / "sei.mkv"
    raw = subprocess.check_output(ffmpeg + [
        "-f", "lavfi", "-i", "testsrc2=size=160x96:rate=5", "-t", "12",
        "-c:v", "libopenh264", "-threads", "1", "-g", "30", "-f", "h264", "-"])
    sei = bytes.fromhex("00 00 00 01 06 06 02 2c 40 80")
    slices = itertools.count(1)

    def insert(match):
        return (sei if next(slices) % 5 == 0 else b"") + match[0]

    stream = re.sub(rb"\x00\x00\x00?\x01[\x01\x21\x41\x61]", insert, raw)
    subprocess.run(ffmpeg + [
        "-framerate", "5", "-f", "h264", "-i", "-", "-c", "copy", "-bsf:v",
        'setts=pts=N/(5*TB):dts=N/(5*TB):duration=1/(5*TB)', clip],
        input=stream, check=True)
    pts = subprocess.check_output([
        BIN / "ffprobe", "-v", "error", "-show_entries", "packet=pts_time",
        "-of", "csv=p=0", clip], text=True)
    if list(map(float, pts.splitlines())) != [i / 5 for i in range(60)]:
        raise RuntimeError("Unexpected frame timestamps")

    # Inspect the finished clip independently of the RTSP source.
    annex_b = subprocess.check_output(ffmpeg + [
        "-i", clip, "-c:v", "copy", "-bsf:v", "h264_mp4toannexb", "-f", "h264", "-"])
    units = re.split(rb"\x00\x00\x00?\x01", annex_b)[1:]
    # Two IDRs leave 58 non-IDR slices, with a marker before every fifth.
    if units.count(sei[4:]) != 11:
        raise RuntimeError("Expected 11 recovery markers in the Matroska clip")

    for port in (8554, 9997):
        with socket.socket() as sock:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            sock.bind(("127.0.0.1", port))
    server = subprocess.Popen(["mediamtx", CONFIG], stdout=sys.stderr)
    stack.callback(stop, server)
    wait_ready([server], set())
    publisher = subprocess.Popen(ffmpeg + [
        "-re", "-stream_loop", "-1", "-i", clip, "-c", "copy", "-f", "rtsp",
        "-rtsp_transport", "tcp", url(clip)])
    stack.callback(stop, publisher)
    wait_ready([server, publisher], {clip.stem})
    time.sleep(1)

    readers = {}
    for transport in ("tcp", "udp"):
        reader = subprocess.Popen([observer, transport, "16"], text=True,
                                  stdin=subprocess.PIPE, stdout=subprocess.PIPE)
        stack.callback(stop, reader)
        reader.stdin.write(url(clip))
        reader.stdin.close()
        readers[transport] = reader
    for transport, reader in readers.items():
        if reader.wait(timeout=41):
            raise RuntimeError(f"{transport} observer failed")
        print(transport, reader.stdout.read().strip())
PY
```

The replay builds the current checkout. Record `git rev-parse HEAD` with
each run. To reproduce the baseline, run this block at server commit
`83ccdd60c44d85ecaf72914f37efecf07447c7a9` with its pinned tools.

For each transport, first check that `keys` is at least two, `spacing_frames`
is `[30]` and `recovery_only` is positive. If any check fails, the keyframe
comparison is inconclusive. The replay verifies 11 recovery markers in
the finished clip before publication. A zero `recovery_only` count after
that check means the observer saw no recovery-only pictures. The report
cannot tell where markers were lost or went unrecognized. Check the
published stream and the observer before drawing conclusions.

When those checks pass, compare `flag_disagreements` with `recovery_only`.

- At the baseline the counts match. The [H.264 assembler](https://github.com/camera-assistant/camera-assistant/blob/83ccdd60c44d85ecaf72914f37efecf07447c7a9/crates/ca-codec/src/h264/frame.rs#L296)
  marks recovery points as keyframes, while the observer counts only IDRs.
- A source implementing decision 12 should report zero disagreements on
  this clip even though recovery points are present. The totals alone
  cannot identify which pictures disagreed. Investigate unexpected counts
  against the assembler and observer at the tested revision.

## Contribute a camera result

Use only a camera you have permission to test. Run locally on Linux on a
trusted network. The observer connects directly, without the worker sandbox,
and opens one session. Use a view-only account. Avoid interrupting recording
on devices with few connection slots. Keep addresses, credentials, serial
numbers, raw logs, captures and footage out of reports.

1. Record the brand, model, firmware, stream role, codec settings, frame rate,
   and whether the UI offers a fixed keyframe interval. Note the configured
   value and units. An observed regular interval alone cannot establish this.
2. From the repository root run `mise install --locked`. In Bash, run the
   following with shell tracing off. Paste the full URL at the hidden prompt.
   The subshell discards the variable on exit.

   ```bash
   (
     set +x
     IFS= read -rs -p 'Camera URL: ' camera_url || exit 1
     printf '\n'
     printf '%s\n' "$camera_url" | mise exec -- cargo run --quiet --locked -p ca-rtsp --example observe -- tcp 180
   )
   ```

3. Repeat with `udp 180` for plain RTSP if supported. For RTSPS use the
   camera's TLS URL and `tcp 180`. The observer uses normal certificate
   verification. Record trust failures separately. Repeat for the substream.
   If authorized, test a resolution change during playback and a separate
   run with intra refresh enabled. Restore settings afterward.
4. Report each run separately using the fields below. Repeat unexpected
   results on a stable connection. Mark unsupported, failed and untested
   cases explicitly. A failed run cannot establish a passing bound.

| Report field | What to include |
|---|---|
| Device and setup | Brand, model, firmware, revision tested, role, settings, duration and transport |
| Outcome | Success or safe error code, video and audio codecs and frame counts |
| Parameter sets | Sizes, SPS and PPS change counts, whether frames continued after a change |
| Refresh | Mode, recovery-only count and flag disagreements. An SEI alone cannot prove the camera uses periodic refresh |
| Keyframes | Fixed interval option, observed spacing in frames, IDR/IRAP count and maximum key gap. Flag gaps ≥60,000 ms even if other frames arrived |
| Stalls | Maximum video arrival gap. Flag gaps ≥5,000 ms |
| Memory | Largest complete video GOP and bytes in the unfinished final GOP. Compare with the default 8 MiB (8,388,608 bytes) fragment limit |
| Fallback | Direct playback result, reproducible failure and any separately verified bridge result. Leave the bridge decision pending without evidence |

Gaps use arrival time and include the wait at both ends of the observation.
The harness measures silence without the runner's reconnect policy. With no
keys, the whole window counts as a key gap. With fewer than two keys, GOP
size is unknown. With at least one key, `trailing_gop_video_bytes` is a lower
bound on the last group, which may already exceed the limit. The observer sums Annex B video payloads from an IDR or
IRAP up to the next one, excluding that next picture. This screens video
against the [default bound](../crates/ca-core/src/recording.rs). The
[current muxer](../crates/ca-mux/src/lib.rs) also counts audio and can cut a
fragment earlier. A video GOP below the bound alone cannot guarantee a
combined fragment fits.
