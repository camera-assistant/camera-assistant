"""Regression checks for the small-host measurement CLI."""

import os
import runpy
import unittest
from pathlib import Path

parse_args = runpy.run_path(Path(__file__).with_name("measure-camera.py"))["parse_args"]


class MeasurementTests(unittest.TestCase):
    def test_only_bare_names_use_path_lookup(self):
        for name in ("./ca-server", "ca-server", "/opt/ca-server"):
            with self.subTest(name=name):
                self.assertEqual(os.fspath(parse_args([name]).binary), name)


if __name__ == "__main__":
    unittest.main()
