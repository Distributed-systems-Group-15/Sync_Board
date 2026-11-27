"""The real thing: `python3 -m synboard.node` processes, kill -9, the benchmark tool."""

import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import unittest
import urllib.request

from ..support import free_port

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


class ProcessCluster(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="synboard-proc-")
        self.addCleanup(shutil.rmtree, self.dir, ignore_errors=True)
        self.infos = {f"n{i}": {"host": "127.0.0.1", "peer_port": free_port(), "http_port": free_port()}
                      for i in (1, 2, 3)}
        self.config = os.path.join(self.dir, "cluster.json")
        with open(self.config, "w") as fh:
            json.dump({"nodes": self.infos}, fh)
        self.processes = {}
        self.addCleanup(self.stop_all)
        for node_id in self.infos:
            self.start(node_id)

    def start(self, node_id, *extra):
        output = open(os.path.join(self.dir, f"{node_id}.out"), "ab")
        self.addCleanup(output.close)
        self.processes[node_id] = subprocess.Popen(
            [sys.executable, "-m", "synboard.node", "--id", node_id, "--config", self.config,
             "--data-dir", os.path.join(self.dir, node_id), "--bind", "127.0.0.1", *extra],
            cwd=ROOT, stdout=output, stderr=subprocess.STDOUT)

    def kill(self, node_id, sig=signal.SIGKILL):
        process = self.processes.pop(node_id)
        process.send_signal(sig)
        return process.wait(timeout=10)

    def stop_all(self):
        for node_id in list(self.processes):
            self.kill(node_id, signal.SIGTERM)

    def status(self, node_id):
        port = self.infos[node_id]["http_port"]
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/api/status", timeout=2) as response:
                return json.loads(response.read())
        except (OSError, ValueError):
            return None

    def wait(self, check, timeout=30, what="condition"):
        deadline = time.time() + timeout
        while time.time() < deadline:
            value = check()
            if value:
                return value
            time.sleep(0.1)
        self.fail(f"timed out waiting for {what}")

    def leader(self):
        statuses = [self.status(n) for n in self.processes]
        if any(s is None for s in statuses):
            return None
        leaders = {s["leader"] for s in statuses}
        roles = [s["node"] for s in statuses if s["role"] == "leader"]
        return roles[0] if len(roles) == 1 and leaders == {roles[0]} else None

    def converged(self):
        statuses = [self.status(n) for n in self.processes]
        if any(s is None for s in statuses):
            return None
        same = len({(s["last_applied"], s["digest"]) for s in statuses}) == 1
        return statuses[0] if same and all(s["last_applied"] == s["commit_index"] for s in statuses) else None

    def benchmark(self, *args):
        nodes = [f"127.0.0.1:{self.infos[n]['http_port']}" for n in self.processes]
        return subprocess.run([sys.executable, os.path.join(ROOT, "scripts", "benchmark.py"),
                               "--nodes", *nodes, *args], capture_output=True, text=True, timeout=120)

    def node_log(self, node_id):
        with open(os.path.join(self.dir, node_id, "node.log")) as fh:
            return fh.read()

    def test_crash_failover_and_recovery(self):
        first = self.wait(self.leader, what="the first leader")
        run = self.benchmark("--clients", "3", "--ops", "20")
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        self.assertIn("replicas identical: YES; all 60 objects present everywhere: YES", run.stdout)
        term = self.status(first)["term"]

        # kill -9: no chance to clean up, like pulling the plug on the process
        self.kill(first)
        second = self.wait(self.leader, what="a new leader")
        self.assertNotEqual(second, first)
        self.assertGreater(self.status(second)["term"], term)
        run = self.benchmark("--clients", "2", "--ops", "20")
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)

        # the crashed node comes back from its files and catches up
        self.start(first)
        status = self.wait(lambda: len(self.processes) == 3 and self.converged(), what="the old leader to catch up")
        self.assertEqual(status["last_applied"], self.status(first)["last_applied"])
        self.assertEqual(self.status(first)["role"], "follower")
        self.assertEqual(self.leader(), second, "coming back must not cost the leader its job")
        self.assertEqual(sum(self.status(first)["boards"].values()), 100)

        for node_id in self.infos:
            log = self.node_log(node_id)
            self.assertNotIn("Traceback", log, node_id)
            self.assertNotIn(" ERROR ", log, node_id)

    def test_join_with_the_command_line_and_clean_shutdown(self):
        self.wait(self.leader, what="a leader")
        self.infos["n4"] = {"host": "127.0.0.1", "peer_port": free_port(), "http_port": free_port()}
        seeds = [f"127.0.0.1:{self.infos[n]['peer_port']}" for n in ("n2", "n3")]
        self.start("n4", "--host", "127.0.0.1", "--peer-port", str(self.infos["n4"]["peer_port"]),
                   "--http-port", str(self.infos["n4"]["http_port"]), "--join", *seeds)
        self.wait(lambda: all((self.status(n) or {}).get("members") == ["n1", "n2", "n3", "n4"]
                              for n in self.processes), what="n4 to join")
        self.wait(self.converged, what="n4 to catch up")

        self.assertEqual(self.kill("n4", signal.SIGTERM), 0, "SIGTERM is a clean exit")
        self.assertIn("node stopped", self.node_log("n4"))

    def test_second_node_on_the_same_ports_gives_up_politely(self):
        self.wait(self.leader, what="a leader")
        duplicate = subprocess.run(
            [sys.executable, "-m", "synboard.node", "--id", "n1", "--config", self.config,
             "--data-dir", os.path.join(self.dir, "copy"), "--bind", "127.0.0.1"],
            cwd=ROOT, capture_output=True, text=True, timeout=30)
        self.assertEqual(duplicate.returncode, 1)
        self.assertIn("cannot start node n1", duplicate.stdout)
        self.assertNotIn("Traceback", duplicate.stdout + duplicate.stderr)

    def test_bad_command_lines(self):
        def run(*args):
            return subprocess.run([sys.executable, "-m", "synboard.node", *args], cwd=ROOT,
                                  capture_output=True, text=True, timeout=30)
        self.assertIn("needs --host", run("--id", "stranger", "--config", self.config).stderr)
        self.assertIn("cannot read cluster file", run("--id", "n1", "--config", "/nonexistent.json").stderr)
        broken = os.path.join(self.dir, "broken.json")
        with open(broken, "w") as fh:
            fh.write('{"nodes": {"n1": {"host": "h"}}}')
        self.assertIn("not a valid cluster file", run("--id", "n1", "--config", broken).stderr)


if __name__ == "__main__":
    unittest.main()
