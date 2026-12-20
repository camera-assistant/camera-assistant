"""Regression tests for the long-GOP RTSP probe."""

import unittest

from serve import check_keyframes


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
