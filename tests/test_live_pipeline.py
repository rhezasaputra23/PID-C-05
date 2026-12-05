"""Docker Compose acceptance seam for the live bus telemetry path."""

from __future__ import annotations

import json
import os
import subprocess
import time
import unittest
from http.client import RemoteDisconnected
from pathlib import Path
from urllib.error import URLError
from urllib.request import urlopen


ROOT = Path(__file__).resolve().parents[1]


class LivePipelineAcceptanceTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.project = f"pidc05-acceptance-{os.getpid()}"
        cls.port = str(15_000 + os.getpid() % 500)
        cls.base_url = f"http://127.0.0.1:{cls.port}"
        cls.compose = [
            "docker", "compose", "--project-name", cls.project,
            "--env-file", ".env.example",
            "-f", "docker-compose.yml", "-f", "docker-compose.live.yml",
            "-f", "docker-compose.acceptance.yml",
        ]
        cls.env = os.environ.copy()
        cls.env["PID_C05_TEST_DASHBOARD_PORT"] = cls.port
        try:
            result = subprocess.run(
                [*cls.compose, "up", "--detach", "simulator", "bridge", "spark-streaming", "dashboard"],
                cwd=ROOT,
                env=cls.env,
                capture_output=True,
                text=True,
                check=False,
                timeout=360,
            )
            if result.returncode:
                raise RuntimeError(
                    "Could not start acceptance stack:\n"
                    f"{result.stdout}\n{result.stderr}"
                )
            cls.positions, cls.kpis = cls.wait_for_live_data()
        except Exception:
            subprocess.run(
                [*cls.compose, "down", "--volumes", "--remove-orphans"],
                cwd=ROOT,
                env=cls.env,
                capture_output=True,
                text=True,
                check=False,
                timeout=60,
            )
            raise

    @classmethod
    def tearDownClass(cls) -> None:
        subprocess.run(
            [*cls.compose, "down", "--volumes", "--remove-orphans"],
            cwd=ROOT,
            env=cls.env,
            capture_output=True,
            text=True,
            check=False,
            timeout=60,
        )

    @classmethod
    def wait_for_live_data(cls) -> tuple[list[dict[str, object]], dict[str, object]]:
        deadline = time.monotonic() + 240
        last_error: Exception | None = None
        while time.monotonic() < deadline:
            try:
                with urlopen(f"{cls.base_url}/api/positions", timeout=3) as response:
                    positions = json.load(response)["positions"]
                with urlopen(f"{cls.base_url}/api/kpis", timeout=3) as response:
                    kpis = json.load(response)["windows"]
                if len(positions) == 20 and kpis.get("1_minute"):
                    return positions, kpis
            except (URLError, TimeoutError, KeyError, ValueError, RemoteDisconnected, OSError) as error:
                last_error = error
            time.sleep(2)

        logs = subprocess.run(
            [*cls.compose, "logs", "--no-color"],
            cwd=ROOT,
            env=cls.env,
            capture_output=True,
            text=True,
            check=False,
            timeout=60,
        )
        raise AssertionError(
            "Twenty bus positions and a Spark KPI window did not reach the API.\n"
            f"Last error: {last_error}\n{logs.stdout}\n{logs.stderr}"
        )

    def compose_exec(self, service: str, *command: str) -> str:
        result = subprocess.run(
            [*self.compose, "exec", "-T", service, *command],
            cwd=ROOT,
            env=self.env,
            capture_output=True,
            text=True,
            check=False,
            timeout=30,
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        return result.stdout.strip()

    def test_fleet_positions_raw_storage_kpis_and_dashboard(self) -> None:
        self.assertEqual(len(self.positions), 20)
        self.assertEqual(len({bus["bus_id"] for bus in self.positions}), 20)
        for bus in self.positions:
            self.assertIn(bus["route_id"], {"R-01", "R-02", "R-03", "R-04"})
            self.assertGreaterEqual(bus["latitude"], -8.1)
            self.assertLessEqual(bus["latitude"], -7.8)
            self.assertGreaterEqual(bus["longitude"], 112.4)
            self.assertLessEqual(bus["longitude"], 112.8)
            self.assertIn(bus["status"], {"moving", "stopped"})

        self.assertTrue(any(self.kpis["1_minute"]))
        with urlopen(self.base_url, timeout=3) as response:
            page = response.read().decode("utf-8")
        self.assertIn('id="map"', page)
        self.assertIn("OpenStreetMap contributors", page)

        raw_count = self.compose_exec(
            "mongodb", "sh", "-c",
            "mongosh --quiet --username \"$MONGO_INITDB_ROOT_USERNAME\" "
            "--password \"$MONGO_INITDB_ROOT_PASSWORD\" --authenticationDatabase admin "
            "--eval \"db.getSiblingDB('pid').raw_telemetry.countDocuments({bus_id: {\\$exists: true}})\"",
        )
        self.assertGreaterEqual(int(raw_count), 20)


if __name__ == "__main__":
    unittest.main()
