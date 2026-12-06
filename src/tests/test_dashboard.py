from __future__ import annotations

import sys
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))

from bus_pipeline.dashboard import app


class DashboardHistoricalApiTest(unittest.TestCase):
    def setUp(self) -> None:
        self.client = app.test_client()

    def test_historical_routes_endpoint_returns_best_worst_and_metrics(self) -> None:
        sample_payload = {
            "window_days": 7,
            "window_start": "2026-11-29T00:00:00+00:00",
            "window_end": "2026-12-06T00:00:00+00:00",
            "routes": [
                {
                    "route_id": "MLG-01",
                    "route_name": "Trans Jatim Koridor I",
                    "scheduled_stops": 100,
                    "observed_stops": 98,
                    "missed_stops": 2,
                    "on_time_stops": 90,
                    "late_stops": 8,
                    "on_time_rate_pct": 90.0,
                    "avg_delay_seconds": 95.0,
                },
                {
                    "route_id": "MLG-02",
                    "route_name": "Trans Jatim Koridor II",
                    "scheduled_stops": 100,
                    "observed_stops": 85,
                    "missed_stops": 15,
                    "on_time_stops": 60,
                    "late_stops": 25,
                    "on_time_rate_pct": 60.0,
                    "avg_delay_seconds": 280.0,
                },
            ],
            "best_route": {
                "route_id": "MLG-01",
                "route_name": "Trans Jatim Koridor I",
                "on_time_rate_pct": 90.0,
            },
            "worst_route": {
                "route_id": "MLG-02",
                "route_name": "Trans Jatim Koridor II",
                "on_time_rate_pct": 60.0,
            },
        }
        with patch("bus_pipeline.dashboard.read_historical_routes", return_value=sample_payload):
            response = self.client.get("/api/historical/routes")

        self.assertEqual(response.status_code, 200)
        body = response.get_json()
        self.assertEqual(body["best_route"]["route_id"], "MLG-01")
        self.assertEqual(body["worst_route"]["route_id"], "MLG-02")
        self.assertEqual(len(body["routes"]), 2)

    def test_historical_data_quality_endpoint_and_index_sections(self) -> None:
        sample_dq = [
            {
                "dirty_type": "missing_coordinates",
                "disposition": "quarantined_missing_coordinates",
                "injected_count": 200,
                "detected_count": 200,
                "handled_count": 200,
                "last_run_id": "run-1",
                "updated_at": "2026-12-06T00:00:00+00:00",
            }
        ]
        with patch("bus_pipeline.dashboard.read_batch_data_quality", return_value=sample_dq):
            dq_resp = self.client.get("/api/historical/data-quality")
        self.assertEqual(dq_resp.status_code, 200)
        self.assertEqual(dq_resp.get_json()["counts"][0]["dirty_type"], "missing_coordinates")

        page = self.client.get("/").get_data(as_text=True)
        self.assertIn('id="historical-routes-grid"', page)
        self.assertIn('id="historical-summary"', page)
        self.assertIn('id="dq-grid"', page)


if __name__ == "__main__":
    unittest.main()
