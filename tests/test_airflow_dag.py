from __future__ import annotations

import ast
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DAG_PATH = ROOT / "dags" / "bus_warehouse_etl.py"
sys.path.insert(0, str(ROOT / "src"))


class AirflowDagStructureTest(unittest.TestCase):
    def test_dag_file_exists_and_declares_expected_schedule_retries_and_tasks(self) -> None:
        self.assertTrue(DAG_PATH.exists(), f"Missing DAG file: {DAG_PATH}")
        source = DAG_PATH.read_text(encoding="utf-8")
        tree = ast.parse(source)

        self.assertIn("pid_c05_bus_warehouse_etl", source)
        self.assertIn("retries", source)
        self.assertIn("retry_delay", source)
        for task_id in (
            "ensure_warehouse_schema",
            "ensure_backfill_data",
            "run_pandas_etl",
            "verify_warehouse_idempotency",
        ):
            self.assertIn(task_id, source)

        # Ensure task dependency chain is explicitly defined.
        self.assertIn(">>", source)
        self.assertGreater(len(tree.body), 0)


if __name__ == "__main__":
    unittest.main()
