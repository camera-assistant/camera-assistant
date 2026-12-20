"""Regression tests for the RTSP sample probes."""

import json
import subprocess
import unittest
from unittest.mock import patch

from serve import check, check_keyframes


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
