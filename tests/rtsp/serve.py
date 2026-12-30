"""Publish the sample recordings on loopback, optionally checking the RTSP output."""

import argparse
import json
import signal
import socket
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path
from urllib.error import URLError
from urllib.request import urlopen

HERE = Path(__file__).resolve().parent
CONFIG = HERE.parents[1] / "crates/ca-testing/mediamtx.yml"
BIN = Path(subprocess.check_output(["mise", "where", "http:ffmpeg-lgpl"], text=True).strip()) / "bin"
SAMPLES = {
    "aac.mkv": ["h264", "aac"],
    "opus.mkv": ["hevc", "opus"],
    "pcmu.mkv": ["h264", "pcm_mulaw"],
    "long-gop.mkv": ["h264"],
    "resize.mpegts": ["h264"],
}


def url(file):
    return f"rtsp://127.0.0.1:8554/{Path(file).stem}"


def wait_ready(processes, names):
    """Wait for our server to start, then for all the publisher tracks."""
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        for process in processes:
            if process.poll() is not None:
                raise RuntimeError(f"{process.args[0]} exited with {process.returncode}")
        try:
            with urlopen("http://127.0.0.1:9997/v3/paths/list", timeout=1) as response:
                paths = json.load(response)["items"]
            if names <= {p["name"] for p in paths if p["ready"]}:
                return
        except (URLError, TimeoutError):
            pass
        time.sleep(0.1)
    raise RuntimeError(f"MediaMTX timed out waiting for {names}")


def check_keyframes(frames):
    # An RTSP join can leave the first decoded frame without a PTS.
    # Probe three loops so two timed keyframes remain even after a late join.
    if "pts_time" not in frames[0]:
        frames = frames[1:]
    keys = [float(f["pts_time"]) for f in frames if f["key_frame"]]
    if len(keys) < 2 or any(abs(b - a - 10) > 0.1 for a, b in zip(keys, keys[1:])):
        raise RuntimeError(f"unexpected keyframe times: {keys}")


def check(file):
    """Decode beyond one loop and check the tracks seen by an RTSP client."""
    seconds = 32 if file == "long-gop.mkv" else 9
    probe = subprocess.run([
        BIN / "ffprobe", "-v", "error", "-rtsp_transport", "tcp",
        "-read_intervals", f"%+{seconds}", "-show_entries",
        "stream=codec_name:frame=width,height,key_frame,pts_time,nb_samples", "-of", "json", url(file),
    ], timeout=50, capture_output=True, text=True)
    # With -v error, even a successful exit can carry decoder failures.
    if probe.returncode or probe.stderr.strip():
        raise RuntimeError(f"{file}: ffprobe exited with {probe.returncode}: {probe.stderr.strip()}")
    result = json.loads(probe.stdout)
    codecs = [s["codec_name"] for s in result["streams"]]
    frames = [f for f in result["frames"] if "width" in f]
    if codecs != SAMPLES[file] or len(frames) < 20:
        raise RuntimeError(f"{file}: got {codecs} and {len(frames)} video frames")
    if len(codecs) == 2 and not any(f.get("nb_samples", 0) for f in result["frames"]):
        raise RuntimeError(f"{file}: no audio decoded")
    if file == "long-gop.mkv":
        check_keyframes(frames)
    if file == "resize.mpegts":
        sizes = [(f["width"], f["height"]) for f in frames]
        changes = sum(a != b for a, b in zip(sizes, sizes[1:]))
        if set(sizes) != {(160, 96), (320, 192)} or changes < 2:
            raise RuntimeError(f"unexpected resolutions: {sizes}")
    print(f"Verified {file}: {codecs}, {len(frames)} frames")


def build_observer():
    build = subprocess.run([
        "cargo", "build", "--locked", "-p", "ca-rtsp", "--example", "observe",
        "--message-format=json-render-diagnostics",
    ], check=True, text=True, stdout=subprocess.PIPE)
    return next(msg["executable"] for msg in map(json.loads, build.stdout.splitlines())
                if msg.get("executable") and msg["target"]["name"] == "observe")


def check_source(observer, file, transport):
    """Read the source's frame subscriptions, independently of ffprobe."""
    seconds = 23 if file == "long-gop.mkv" else 9
    output = subprocess.check_output(
        [observer, transport, str(seconds)], input=url(file), text=True, timeout=seconds + 25,
    )
    print(file, transport, output.strip(), flush=True)
    validate_source(file, json.loads(output))


def validate_source(file, report):
    names = {"hevc": "h265", "aac": "aac_lc", "pcm_mulaw": "pcmu"}
    expected = [names.get(codec, codec) for codec in SAMPLES[file]]
    actual = [report["video"]] + ([report["audio"]] if report["audio"] else [])
    # Nine seconds yield over 400 audio frames. Allow for startup and scheduling.
    if actual != expected or (len(expected) == 2 and report["audio_frames"] < 300):
        raise RuntimeError(f"{file}: missing or unexpected tracks")
    # Recordings run at 5 fps for 9 or 23 seconds. Allow two seconds of slack.
    minimum = 105 if file == "long-gop.mkv" else 35
    if report["frames"] < minimum or report["keys"] < 2 or report["flag_disagreements"]:
        raise RuntimeError(f"{file}: insufficient frames or wrong keyframe flags")
    # With at least two keys, both the completed and open GOP contain a key picture.
    totals = (report["max_gop_video_bytes"], report["trailing_gop_video_bytes"])
    if any(total is None or total <= 0 for total in totals):
        raise RuntimeError(f"{file}: missing or empty video GOP")
    largest = max(totals)
    if report["max_video_gap_ms"] >= 5000 or largest > 8 * 1024 * 1024:
        raise RuntimeError(f"{file}: stall or oversized video GOP")
    spacing = {"long-gop.mkv": 50, "opus.mkv": 1}.get(file, 5)
    if report["spacing_frames"] != [spacing] or report["max_key_gap_ms"] > spacing * 200 + 1000:
        raise RuntimeError(f"{file}: unexpected keyframe interval")
    if file == "opus.mkv" and report["keys"] != report["frames"]:
        raise RuntimeError("expected all IRAP pictures")
    if file == "resize.mpegts" and (
        report["sizes"] != [[160, 96], [320, 192]] or report["sps_changes"] < 2
    ):
        raise RuntimeError("missing in-band resolution switches")


def stop(process):
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=3)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true", help="probe every stream and exit")
    parser.add_argument("--source", action="store_true", help="check ca-rtsp over TCP and UDP")
    args = parser.parse_args()
    observer = build_observer() if args.source else None
    # Never publish into a MediaMTX instance already running on the default ports.
    for port in (8554, 9997):
        with socket.socket() as sock:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            sock.bind(("127.0.0.1", port))
    with ExitStack() as stack:
        server = subprocess.Popen(["mediamtx", CONFIG])
        stack.callback(stop, server)
        processes = [server]
        wait_ready(processes, set())
        for file in SAMPLES:
            publisher = subprocess.Popen([
                BIN / "ffmpeg", "-nostdin", "-loglevel", "error", "-re", "-stream_loop", "-1",
                "-i", HERE / file, "-c", "copy", "-f", "rtsp", "-rtsp_transport", "tcp", url(file),
            ])
            stack.callback(stop, publisher)
            processes.append(publisher)
        wait_ready(processes, {Path(f).stem for f in SAMPLES})
        for file in SAMPLES:
            print(url(file), flush=True)
        if args.check or observer:
            with ThreadPoolExecutor(max_workers=3 * len(SAMPLES)) as pool:
                jobs = [pool.submit(check, file) for file in SAMPLES] if args.check else []
                if observer:
                    jobs.extend(pool.submit(check_source, observer, file, transport)
                                for file in SAMPLES for transport in ("tcp", "udp"))
                for job in jobs:
                    job.result()
        else:
            while all(p.poll() is None for p in processes):
                time.sleep(1)
            raise RuntimeError("MediaMTX or a publisher exited unexpectedly")


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, signal.default_int_handler)
    try:
        main()
    except KeyboardInterrupt:
        pass
