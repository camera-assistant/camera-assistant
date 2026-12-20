"""Regression tests for the server boundaries in .cargo/layering.toml."""

import unittest

from check_crate_layering import CONFIG, parse, violations


class LayeringTests(unittest.TestCase):
    def setUp(self):
        self.config = parse(CONFIG.read_text())

    def edge(self, source, target, kind=None):
        members = {
            source: {"dependencies": [{"name": target, "kind": kind}]},
            target: {"dependencies": []},
        }
        return violations(self.config, members)

    def test_only_supervisor_hosts_the_api_until_the_process_split(self):
        self.assertEqual(self.config["dependents"]["ca-api"], ["ca-supervisor"])
        self.assertEqual(self.edge("ca-supervisor", "ca-api"), [])
        self.assertIn("edge not allowed", self.edge("ca-rtsp", "ca-api")[0])

    def test_an_allowed_edge_cannot_bypass_the_contract(self):
        contract = "ca-detect-contract"
        self.config["dependents"][contract] = ["ca-server"]
        self.config["dependents"]["ca-detect-cpu"] = ["ca-server", contract]
        self.assertEqual(self.edge("ca-server", contract), [])
        for source in ["ca-server", contract]:
            for kind in [None, "build", "dev"]:
                with self.subTest(source=source, kind=kind):
                    errors = self.edge(source, "ca-detect-cpu", kind)
                    self.assertIn("use the detection contract", errors[0])


if __name__ == "__main__":
    unittest.main()
