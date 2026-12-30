"""Regression tests for the RTSP sample probes."""

import json
import subprocess
import unittest
from unittest.mock import patch

from serve import check, check_keyframes, validate_source


class ProbeTests(unittest.TestCase):
    def test_unsuccessful_exit_without_diagnostics(self):
        probe = subprocess.CompletedProcess(["ffprobe"], 1, "", "")
        with patch("serve.subprocess.run", return_value=probe):
            with self.assertRaisesRegex(RuntimeError, "aac.mkv.*exited with 1"):
                check("aac.mkv")

    def test_decode_error_with_successful_exit_and_enough_frames(self):
        output = json.dumps({
            "streams": [{"codec_name": "h264"}, {"codec_name": "aac"}],
            "frames": [{"width": 160}] * 20 + [{"nb_samples": 1024}],
        })
        probe = subprocess.CompletedProcess(["ffprobe"], 0, output, "error decoding frame")
        with patch("serve.subprocess.run", return_value=probe):
            with self.assertRaisesRegex(RuntimeError, "aac.mkv.*error decoding frame"):
                check("aac.mkv")


class SourceTests(unittest.TestCase):
    report = dict(video="h264", audio=None, audio_frames=0, frames=115, keys=2,
                  flag_disagreements=0, max_video_gap_ms=200, max_gop_video_bytes=12345,
                  spacing_frames=[50], max_key_gap_ms=10000, trailing_gop_video_bytes=1200)

    def test_long_gop(self):
        validate_source("long-gop.mkv", self.report)
        for field, value in (("keys", 1), ("frames", 19), ("flag_disagreements", 1),
                             ("max_video_gap_ms", 5000), ("max_gop_video_bytes", 8388609),
                             ("trailing_gop_video_bytes", 8388609), ("spacing_frames", [49, 50]), ("audio", "opus")):
            with self.subTest(field=field), self.assertRaises(RuntimeError):
                validate_source("long-gop.mkv", self.report | {field: value})

    def test_requires_positive_complete_and_trailing_gop_bytes(self):
        for field in ("max_gop_video_bytes", "trailing_gop_video_bytes"):
            for value in (0, None):
                with self.subTest(field=field, value=value), self.assertRaises(RuntimeError):
                    validate_source("long-gop.mkv", self.report | {field: value})

    def test_requires_audio_and_irap(self):
        opus = self.report | dict(video="h265", audio="opus", frames=45, keys=45, audio_frames=450,
                                  spacing_frames=[1], max_key_gap_ms=230)
        validate_source("opus.mkv", opus)
        for change in (dict(audio_frames=0), dict(keys=44), dict(video="h264")):
            with self.assertRaises(RuntimeError):
                validate_source("opus.mkv", opus | change)

    def test_requires_sustained_audio_and_regular_idrs(self):
        aac = self.report | dict(audio="aac_lc", frames=45, keys=9, audio_frames=420,
                                 spacing_frames=[5], max_key_gap_ms=1020)
        validate_source("aac.mkv", aac)
        for change in (dict(audio_frames=1), dict(spacing_frames=[40]), dict(max_key_gap_ms=8000)):
            with self.subTest(change=change), self.assertRaises(RuntimeError):
                validate_source("aac.mkv", aac | change)

    def test_requires_both_sizes_and_repeated_switches(self):
        resize = self.report | dict(sizes=[[160, 96], [320, 192]], sps_changes=2,
                                    spacing_frames=[5], max_key_gap_ms=1010)
        validate_source("resize.mpegts", resize)
        for change in (dict(sps_changes=1), dict(sizes=[[160, 96]])):
            with self.assertRaises(RuntimeError):
                validate_source("resize.mpegts", resize | change)


class KeyframeTests(unittest.TestCase):
    def test_first_keyframe_without_timestamp(self):
        check_keyframes([
            {"key_frame": 1},
            {"key_frame": 0, "pts_time": "0.2"},
            {"key_frame": 1, "pts_time": "10"},
            {"key_frame": 1, "pts_time": "20"},
        ])

    def test_requires_a_complete_timed_interval(self):
        with self.assertRaises(RuntimeError):
            check_keyframes([{"key_frame": 1}, {"key_frame": 1, "pts_time": "10"}])

    def test_rejects_short_interval(self):
        with self.assertRaises(RuntimeError):
            check_keyframes([{"key_frame": 1, "pts_time": t} for t in ("0", "5", "15")])


if __name__ == "__main__":
    unittest.main()
