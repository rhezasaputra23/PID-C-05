"""Compose-level acceptance test for the first clean bus position."""

from __future__ import annotations

import json
import os
import subprocess
import time
import unittest
from pathlib import Path
from urllib.error import URLError
from urllib.request import urlopen


ROOT = Path(__file__).resolve().parents[1]
MESSAGE_ID = "smoke-bus-001"


class LivePipelineAcceptanceTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.project = f"pidc05-acceptance-{os.getpid()}"
        cls.compose = ["docker", "compose", "--project-name", cls.project]
        try:
            result = subprocess.run(
                [*cls.compose, "up", "--detach", "--build"],
                cwd=ROOT,
                capture_output=True,
                text=True,
                check=False,
            )
            if result.returncode:
                raise RuntimeError(
                    "Could not start the Compose acceptance stack:\n"
                    f"{result.stdout}\n{result.stderr}"
                )

            cls.base_url = os.environ.get("PID_C05_BASE_URL", "http://127.0.0.1:5000")
            cls.position = cls.wait_for_position()
        except Exception:
            subprocess.run(
                [*cls.compose, "down", "--volumes", "--remove-orphans"],
                cwd=ROOT,
                capture_output=True,
                text=True,
                check=False,
            )
            raise

    @classmethod
    def tearDownClass(cls) -> None:
        subprocess.run(
            [*cls.compose, "down", "--volumes", "--remove-orphans"],
            cwd=ROOT,
            capture_output=True,
            text=True,
            check=False,
        )

    @classmethod
    def wait_for_position(cls) -> dict[str, object]:
        deadline = time.monotonic() + 180
        last_error: Exception | None = None
        while time.monotonic() < deadline:
            try:
                with urlopen(f"{cls.base_url}/api/positions", timeout=2) as response:
                    payload = json.load(response)
                positions = payload["positions"]
                position = next(
                    item for item in positions if item["message_id"] == MESSAGE_ID
                )
                return position
            except (URLError, TimeoutError, KeyError, StopIteration, ValueError) as error:
                last_error = error
                time.sleep(1)

        logs = subprocess.run(
            [*cls.compose, "logs", "--no-color"],
            cwd=ROOT,
            capture_output=True,
            text=True,
            check=False,
        )
        raise AssertionError(
            "The clean bus position did not reach the live API within 180 seconds.\n"
            f"Last error: {last_error}\n{logs.stdout}\n{logs.stderr}"
        )

    def compose_exec(self, service: str, *command: str) -> str:
        result = subprocess.run(
            [*self.compose, "exec", "-T", service, *command],
            cwd=ROOT,
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        return result.stdout.strip()

    def test_clean_position_is_visible_and_persisted(self) -> None:
        self.assertEqual(self.position["bus_id"], "BUS-001")
        self.assertEqual(self.position["message_id"], MESSAGE_ID)
        self.assertAlmostEqual(self.position["latitude"], -7.9666)
        self.assertAlmostEqual(self.position["longitude"], 112.6326)

        with urlopen(self.base_url, timeout=2) as response:
            page = response.read().decode("utf-8")
        self.assertIn('id="bus-map"', page)

        raw_count = self.compose_exec(
            "mongo",
            "mongosh",
            "--quiet",
            "--username",
            "pid",
            "--password",
            "change-me",
            "--authenticationDatabase",
            "admin",
            "--eval",
            f"db.getSiblingDB('pid').telemetry.countDocuments({{message_id: '{MESSAGE_ID}'}})",
        )
        self.assertEqual(raw_count, "1")

        position_count = self.compose_exec(
            "postgres",
            "psql",
            "-U",
            "pid",
            "-d",
            "pid",
            "-tAc",
            f"SELECT count(*) FROM current_positions WHERE message_id = '{MESSAGE_ID}'",
        )
        self.assertEqual(position_count, "1")


if __name__ == "__main__":
    unittest.main()
