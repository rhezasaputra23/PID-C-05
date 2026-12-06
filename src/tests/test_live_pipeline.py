"""Compose-level acceptance test for the live bus fleet."""

from __future__ import annotations

import json
import os
import subprocess
import time
import unittest
from datetime import datetime
from http.client import RemoteDisconnected
from pathlib import Path
from urllib.error import URLError
from urllib.request import urlopen


ROOT = Path(__file__).resolve().parents[2]
BUS_COUNT = 20
EXPECTED_BUS_IDS = {f"BUS-{number:03d}" for number in range(1, BUS_COUNT + 1)}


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
                encoding="utf-8",
                errors="replace",
                check=False,
            )
            if result.returncode:
                raise RuntimeError(
                    "Could not start the Compose acceptance stack:\n"
                    f"{result.stdout}\n{result.stderr}"
                )

            cls.base_url = os.environ.get("PID_C05_BASE_URL", "http://127.0.0.1:5000")
            cls.positions = cls.wait_for_fleet()
        except Exception:
            subprocess.run(
                [*cls.compose, "down", "--volumes", "--remove-orphans"],
                cwd=ROOT,
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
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
            encoding="utf-8",
            errors="replace",
            check=False,
        )

    @classmethod
    def wait_for_fleet(cls) -> dict[str, dict[str, object]]:
        deadline = time.monotonic() + 180
        last_error: Exception | None = None
        while time.monotonic() < deadline:
            try:
                with urlopen(f"{cls.base_url}/api/positions", timeout=2) as response:
                    payload = json.load(response)
                positions = {
                    position["bus_id"]: position
                    for position in payload["positions"]
                }
                if EXPECTED_BUS_IDS.issubset(positions):
                    return positions
            except (
                RemoteDisconnected,
                ConnectionResetError,
                URLError,
                TimeoutError,
                OSError,
                KeyError,
                ValueError,
            ) as error:
                last_error = error
            time.sleep(1)

        logs = subprocess.run(
            [*cls.compose, "logs", "--no-color"],
            cwd=ROOT,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            check=False,
        )
        raise AssertionError(
            "The 20-bus fleet did not reach the live API within 180 seconds.\n"
            f"Last error: {last_error}\n{logs.stdout}\n{logs.stderr}"
        )

    @classmethod
    def wait_for_next_tick(
        cls, initial_positions: dict[str, dict[str, object]]
    ) -> dict[str, dict[str, object]]:
        initial_times = {
            bus_id: datetime.fromisoformat(position["event_time"])
            for bus_id, position in initial_positions.items()
        }
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            with urlopen(f"{cls.base_url}/api/positions", timeout=2) as response:
                positions = {
                    position["bus_id"]: position
                    for position in json.load(response)["positions"]
                }
            if EXPECTED_BUS_IDS.issubset(positions) and all(
                datetime.fromisoformat(positions[bus_id]["event_time"])
                > initial_times[bus_id]
                for bus_id in EXPECTED_BUS_IDS
            ):
                return positions
            time.sleep(1)
        raise AssertionError("The live fleet positions did not advance for every bus.")

    def compose_exec(self, service: str, *command: str) -> str:
        result = subprocess.run(
            [*self.compose, "exec", "-T", service, *command],
            cwd=ROOT,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            check=False,
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        return result.stdout.strip()

    def test_live_fleet_is_visible_and_persisted(self) -> None:
        self.assertEqual(set(self.positions), EXPECTED_BUS_IDS)
        route_ids = {
            position["route_id"] for position in self.positions.values()
        }
        route_counts = {
            route_id: sum(
                position["route_id"] == route_id
                for position in self.positions.values()
            )
            for route_id in route_ids
        }
        self.assertEqual(
            route_counts,
            {"MLG-01": 10, "MLG-02": 10},
        )
        self.wait_for_next_tick(self.positions)

        with urlopen(self.base_url, timeout=2) as response:
            page = response.read().decode("utf-8")
        self.assertIn('id="bus-map"', page)
        self.assertIn('id="stops-message"', page)
        self.assertIn('id="routes-message"', page)
        self.assertIn('id="signature-feed"', page)
        self.assertIn('id="historical-routes-grid"', page)
        self.assertIn('id="dq-grid"', page)
        self.assertIn("Halte + geofence 50 m", page)
        self.assertIn("Koridor I · Biru", page)
        self.assertIn("Koridor II · Oranye", page)

        with urlopen(f"{self.base_url}/api/signature", timeout=2) as response:
            signature_feed = json.load(response)
        self.assertEqual(set(signature_feed), {"events", "alerts"})
        self.assertIsInstance(signature_feed["events"], list)
        self.assertIsInstance(signature_feed["alerts"], list)

        with urlopen(f"{self.base_url}/api/stops", timeout=2) as response:
            stops = json.load(response)["stops"]
        self.assertEqual(len(stops), 11)
        self.assertEqual(
            next(stop for stop in stops if stop["stop_id"] == "TJ1-HR")[
                "route_ids"
            ],
            ["MLG-01", "MLG-02"],
        )

        with urlopen(f"{self.base_url}/api/routes", timeout=2) as response:
            routes = json.load(response)["routes"]
        self.assertEqual(
            {route["route_id"] for route in routes},
            {"MLG-01", "MLG-02"},
        )
        self.assertTrue(all(len(route["points"]) >= 50 for route in routes))
        for route in routes:
            self.assertEqual(route["points"][0], route["points"][-1])

        with urlopen(f"{self.base_url}/api/data-quality", timeout=2) as response:
            dq_payload = json.load(response)
        self.assertEqual(
            {item["dirty_type"] for item in dq_payload["counts"]},
            {
                "missing_coordinates",
                "gps_jump",
                "duplicate",
                "late_out_of_order",
            },
        )
        for item in dq_payload["counts"]:
            self.assertEqual(item["detected_count"], item["handled_count"])
            self.assertGreaterEqual(item["injected_count"], 0)

        with urlopen(f"{self.base_url}/api/kpis", timeout=2) as response:
            kpi_payload = json.load(response)
        windows = {item["window_minutes"]: item for item in kpi_payload["windows"]}
        self.assertEqual(set(windows), {1, 15})
        for window_minutes in (1, 15):
            kpi = windows[window_minutes]
            self.assertGreater(kpi["sample_count"], 0)
            self.assertEqual(kpi["moving_buses"] + kpi["stopped_buses"], BUS_COUNT)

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
            "db.getSiblingDB('pid').telemetry."
            "countDocuments({vehicle_id: {$regex: '^BUS-'}})",
        )
        self.assertGreaterEqual(int(raw_count), BUS_COUNT)

        position_count = self.compose_exec(
            "postgres",
            "psql",
            "-U",
            "pid",
            "-d",
            "pid",
            "-tAc",
            "SELECT count(*) FROM current_positions WHERE bus_id LIKE 'BUS-%'",
        )
        self.assertEqual(position_count, str(BUS_COUNT))
        signature_state_count = self.compose_exec(
            "postgres",
            "psql",
            "-U",
            "pid",
            "-d",
            "pid",
            "-tAc",
            "SELECT count(*) FROM signature_state WHERE bus_id LIKE 'BUS-%'",
        )
        self.assertEqual(signature_state_count, str(BUS_COUNT))

    def test_mysql_master_data_is_seeded(self) -> None:
        counts = self.compose_exec(
            "mysql",
            "mysql",
            "--batch",
            "--skip-column-names",
            "--user=pid",
            "--password=change-me",
            "pid",
            "-e",
            "SELECT (SELECT COUNT(*) FROM routes), "
            "(SELECT COUNT(*) FROM stops), "
            "(SELECT COUNT(*) FROM route_stops), "
            "(SELECT COUNT(*) FROM bus_schedules), "
            "(SELECT COUNT(*) FROM bus_schedules "
            "WHERE repeat_interval_minutes IN (190, 220)), "
            "(SELECT COUNT(*) FROM routes "
            "WHERE JSON_LENGTH(road_geometry_json) >= 50)",
        )
        self.assertEqual(counts, "2\t11\t26\t20\t20\t2")

    def test_z_airflow_backfill_etl_and_historical_warehouse(self) -> None:
        deadline = time.monotonic() + 240
        hist_payload: dict[str, object] | None = None
        last_error: Exception | None = None
        while time.monotonic() < deadline:
            try:
                with urlopen(f"{self.base_url}/api/historical/routes", timeout=3) as response:
                    payload = json.load(response)
                if len(payload.get("routes", [])) == 2:
                    hist_payload = payload
                    break
            except (
                RemoteDisconnected,
                ConnectionResetError,
                URLError,
                TimeoutError,
                OSError,
                KeyError,
                ValueError,
            ) as error:
                last_error = error
            time.sleep(2)

        self.assertIsNotNone(
            hist_payload,
            f"Historical route warehouse did not populate within 240s (last error: {last_error})",
        )
        assert hist_payload is not None
        self.assertEqual(len(hist_payload["routes"]), 2)
        self.assertEqual(hist_payload["best_route"]["route_id"], "MLG-01")
        self.assertEqual(hist_payload["worst_route"]["route_id"], "MLG-02")
        self.assertGreater(hist_payload["best_route"]["on_time_rate_pct"], 75.0)
        for route in hist_payload["routes"]:
            self.assertGreater(route["scheduled_stops"], 3000)
            self.assertEqual(
                route["observed_stops"] + route["missed_stops"],
                route["scheduled_stops"],
            )
            self.assertGreaterEqual(route["on_time_rate_pct"], 0.0)
            self.assertLessEqual(route["on_time_rate_pct"], 100.0)

        with urlopen(f"{self.base_url}/api/historical/data-quality", timeout=3) as response:
            batch_dq = json.load(response)
        self.assertEqual(len(batch_dq["counts"]), 4)
        dq_by_type = {item["dirty_type"]: item for item in batch_dq["counts"]}
        for dirty_type in ("missing_coordinates", "gps_jump", "duplicate"):
            self.assertEqual(
                dq_by_type[dirty_type]["detected_count"],
                dq_by_type[dirty_type]["injected_count"],
                dirty_type,
            )
        for item in batch_dq["counts"]:
            self.assertGreater(item["injected_count"], 0)
            self.assertGreater(item["detected_count"], 0)
            self.assertEqual(item["detected_count"], item["handled_count"])

        backfill_total = self.compose_exec(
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
            "db.getSiblingDB('pid').backfill_runs.findOne({_id:'7d-backfill'}).total_messages",
        )
        self.assertEqual(int(backfill_total), 7 * 24 * 60 * 20)

        dim_counts = self.compose_exec(
            "postgres",
            "psql",
            "-U",
            "pid",
            "-d",
            "pid",
            "-tAc",
            "SELECT (SELECT count(*) FROM dim_route), "
            "(SELECT count(*) FROM dim_bus), "
            "(SELECT count(*) FROM dim_stop), "
            "(SELECT count(*) FROM dim_time), "
            "(SELECT count(*) FROM fact_stop_event)",
        )
        parts = [int(value) for value in dim_counts.split("|")]
        self.assertEqual(parts[:3], [2, 20, 11])
        self.assertGreater(parts[3], 0)
        initial_fact_count = parts[4]
        self.assertGreater(initial_fact_count, 0)

        # Verify Airflow DAG run succeeded and re-running ETL is idempotent without stopping live services.
        dag_runs = self.compose_exec(
            "airflow",
            "airflow",
            "dags",
            "list-runs",
            "-d",
            "pid_c05_bus_warehouse_etl",
        )
        self.assertIn("pid_c05_bus_warehouse_etl", dag_runs)

        self.compose_exec("airflow", "python", "-m", "bus_pipeline.etl")
        second_fact_count = int(
            self.compose_exec(
                "postgres",
                "psql",
                "-U",
                "pid",
                "-d",
                "pid",
                "-tAc",
                "SELECT count(*) FROM fact_stop_event",
            )
        )
        self.assertEqual(second_fact_count, initial_fact_count)


if __name__ == "__main__":
    unittest.main()
