import contextlib
import importlib.util
import io
import os
import tempfile
import types
import unittest
from pathlib import Path
from unittest import mock

SKILL = Path(__file__).resolve().parent.parent / "skills" / "cluster-monitor"
spec = importlib.util.spec_from_file_location("clusters", SKILL / "scripts" / "clusters.py")
c = importlib.util.module_from_spec(spec)
spec.loader.exec_module(c)

NOW = "@@now 2026-01-01T00:00:00\n"


class Base(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.dir = Path(tmp.name).resolve()
        (self.dir / ".clusters").mkdir()
        (self.dir / ".clusters" / "sites.toml").write_text((SKILL / "assets" / "sites.example.toml").read_text())
        self.addCleanup(os.chdir, os.getcwd())
        (self.dir / "sub").mkdir()
        os.chdir(self.dir / "sub")
        with mock.patch.dict(os.environ):
            os.environ.pop("CLUSTERS_CONFIG", None)
            c.load_config()

    def job(self, header):
        p = self.dir / "job.sh"
        p.write_text(f"#!/bin/bash\n{header}\ntrue\n")
        return p


class Needs(Base):
    def test_config_is_found_from_a_subfolder(self):
        self.assertEqual(c.PROJECT, self.dir)

    def test_header(self):
        n = c.parse_need(self.job("#NEEDS gpus=2 hours=0.5"))
        self.assertEqual((n["gpus"], n["hours"], n["mem"], n["arch"]), (2, 0.5, 16, "any"))

    def test_unknown_key_is_refused(self):
        with self.assertRaises(SystemExit):
            c.parse_need(self.job("#NEEDS gpu=2"))

    def matching(self, header):
        n, site = c.parse_need(self.job(header)), c.SITES["alpha"]
        return {k for k, p in site["pool"].items() if c.fits(p, site, n)}

    def test_fits(self):
        self.assertEqual(self.matching("#NEEDS gpus=1 hours=1"), {"a100", "a100-short"})
        self.assertEqual(self.matching("#NEEDS gpus=1 hours=2"), {"a100"})
        self.assertEqual(self.matching("#NEEDS gpus=4 hours=1"), {"a100"})
        self.assertEqual(self.matching("#NEEDS gpus=0"), {"cpu"})
        self.assertEqual(self.matching("#NEEDS gpus=1 sm=89,90"), set())
        self.assertEqual(self.matching("#NEEDS gpus=1 arch=aarch64"), set())
        self.assertEqual(self.matching("#NEEDS gpus=1 vram=48"), set())


class Parsing(Base):
    def test_gpu_count_skips_bad_nodes_and_duplicates(self):
        text = """n1 gpu:a100:4(S:0-3) gpu:a100:1(IDX:0) mixed
n1 gpu:a100:4(S:0-3) gpu:a100:1(IDX:0) mixed
n2 gpu:a100:4 gpu:a100:0(IDX:N/A) idle
n3 gpu:a100:4 gpu:a100:0(IDX:N/A) drained
n4 gpu:a100:4 gpu:a100:0(IDX:N/A) idle*
n5 gpu:a100l:8 gpu:a100l:0 idle"""
        self.assertEqual(c.count_gpus(text, "a100"), (7, 16))

    def test_balances(self):
        text = "Project Summary\nAccount  Balance(Hours)\n-------  -----\nmy-gpu-account   111   995  name\nover  -3  0\n"
        self.assertEqual(c.parse_balances(text), {"my-gpu-account": 111, "over": -3})


class Ranking(Base):
    def rows(self, answer, balance, header="#NEEDS gpus=1 hours=1"):
        site = c.SITES["alpha"]
        n = c.parse_need(self.job(header))
        pools = {k: p for k, p in site["pool"].items() if c.fits(p, site, n)}
        return {r["pool"]: r for r in c.judge(site, pools, n, NOW + answer, balance)}

    START = "sbatch: Job 1 to start at 2026-01-01T{} a using 4 processors on nodes n1 in partition gpu\n"

    def test_wait_and_cost_trade_off(self):
        r = self.rows("@@pool a100\n" + self.START.format("05:00:00") + "@@pool a100-short\n" + self.START.format("01:00:00"),
                      {"my-gpu-account": 100})
        self.assertEqual((r["a100"]["wait"], r["a100-short"]["wait"], r["a100-short"]["cost"]), (5, 1, 2))
        self.assertLess(r["a100-short"]["score"], r["a100"]["score"])

    def test_reserve_is_kept(self):
        r = self.rows("@@pool a100\n" + self.START.format("01:00:00"), {"my-gpu-account": 20.5})
        self.assertIsNone(r["a100"]["wait"])
        self.assertIn("reserve", r["a100"]["why"])

    def test_unreadable_balance_blocks_a_paid_pool(self):
        r = self.rows("@@pool a100\n" + self.START.format("01:00:00"), {})
        self.assertIsNone(r["a100"]["wait"])

    def test_slurm_refusal_is_reported(self):
        r = self.rows("@@pool a100\nallocation failure: Invalid account\n", {"my-gpu-account": 100})
        self.assertIn("Invalid account", r["a100"]["why"])


class Submit(Base):
    def test_submit_then_jobs(self):
        sent = []

        def fake_ssh(name, script, timeout=90):
            sent.append(script)
            if script == "accounts":
                return "my-gpu-account 100 200 x\n", "", 0
            if "--test-only" in script:
                return NOW + "@@pool a100\n" + Ranking.START.format("01:00:00"), "", 0
            if script.startswith("sbatch --parsable"):
                return "Welcome\n4242\n", "", 0
            if script.startswith("sacct"):
                return "4242|COMPLETED|00:01:00|n1\n", "", 0
            return "", "", 0

        rsync = mock.Mock()
        out = io.StringIO()
        script = self.job("#NEEDS gpus=1 hours=2")
        with mock.patch.object(c, "ssh", fake_ssh), mock.patch.object(c.subprocess, "run", rsync), \
                contextlib.redirect_stdout(out):
            with self.assertRaisesRegex(SystemExit, "Not submitted"):
                c.cmd_submit(types.SimpleNamespace(script=str(script), args=[], max_wait=0.5))
            self.assertFalse([s for s in sent if s.startswith("sbatch --parsable")])
            c.cmd_submit(types.SimpleNamespace(script=str(script), args=["--seed", "1 2"], max_wait=24))
            c.cmd_watch(types.SimpleNamespace(ids=["4242"], every=0))
        cmd = next(s for s in sent if s.startswith("sbatch --parsable"))
        self.assertIn("--account=my-gpu-account", cmd)
        self.assertIn("--gpus-per-node=1", cmd)
        self.assertTrue(cmd.endswith("/code/job.sh --seed '1 2'"))
        self.assertIn("--exclude=.clusters", rsync.call_args[0][0])
        self.assertIn("4242 job: COMPLETED", out.getvalue())

    def test_only_own_jobs_can_be_cancelled(self):
        with self.assertRaises(SystemExit):
            c.cmd_cancel(types.SimpleNamespace(id="999"))


if __name__ == "__main__":
    unittest.main()
