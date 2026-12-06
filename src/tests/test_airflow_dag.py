from __future__ import annotations

import ast
import importlib.util
import sys
import types
import unittest
from datetime import timedelta
from pathlib import Path
from unittest.mock import MagicMock, patch

ROOT = Path(__file__).resolve().parents[2]
DAG_PATH = ROOT / "src" / "dags" / "bus_warehouse_etl.py"
sys.path.insert(0, str(ROOT / "src"))


def _load_dag_module_with_stub_airflow() -> types.ModuleType:
    """Import src/dags/bus_warehouse_etl.py using a lightweight Airflow stub when outside container."""
    airflow_mod = types.ModuleType("airflow")
    operators_mod = types.ModuleType("airflow.operators")
    python_op_mod = types.ModuleType("airflow.operators.python")

    class StubTask:
        def __init__(self, *, task_id: str, python_callable: object, **kwargs: object) -> None:
            self.task_id = task_id
            self.python_callable = python_callable
            self.downstream: list[str] = []

        def __rshift__(self, other: StubTask) -> StubTask:
            self.downstream.append(other.task_id)
            return other

    class StubDAG:
        def __init__(self, **kwargs: object) -> None:
            self.kwargs = kwargs
            self.tasks: dict[str, StubTask] = {}

        def __enter__(self) -> StubDAG:
            return self

        def __exit__(self, *args: object) -> None:
            return None

    airflow_mod.DAG = StubDAG  # type: ignore[attr-defined]
    python_op_mod.PythonOperator = StubTask  # type: ignore[attr-defined]

    with patch.dict(
        sys.modules,
        {
            "airflow": airflow_mod,
            "airflow.operators": operators_mod,
            "airflow.operators.python": python_op_mod,
        },
    ):
        spec = importlib.util.spec_from_file_location("bus_warehouse_etl_test", DAG_PATH)
        assert spec is not None and spec.loader is not None
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module


class AirflowDagStructureTest(unittest.TestCase):
    def test_dag_file_exists_and_declares_expected_schedule_retries_and_tasks(self) -> None:
        self.assertTrue(DAG_PATH.exists(), f"Missing DAG file: {DAG_PATH}")
        source = DAG_PATH.read_text(encoding="utf-8")
        tree = ast.parse(source)
        self.assertGreater(len(tree.body), 0)

        dag_mod = _load_dag_module_with_stub_airflow()
        self.assertEqual(dag_mod.dag.kwargs["dag_id"], "pid_c05_bus_warehouse_etl")
        self.assertEqual(dag_mod.dag.kwargs["schedule"], "@daily")
        self.assertFalse(dag_mod.dag.kwargs["catchup"])
        self.assertEqual(dag_mod.dag.kwargs["max_active_runs"], 1)
        self.assertEqual(dag_mod.default_args["retries"], 2)
        self.assertEqual(dag_mod.default_args["retry_delay"], timedelta(minutes=2))

        self.assertEqual(dag_mod.ensure_schema_task.downstream, ["ensure_backfill_data"])
        self.assertEqual(dag_mod.ensure_backfill_task.downstream, ["run_pandas_etl"])
        self.assertEqual(dag_mod.run_etl_task.downstream, ["verify_warehouse_idempotency"])

    def test_ensure_backfill_task_skips_when_run_already_exists(self) -> None:
        dag_mod = _load_dag_module_with_stub_airflow()
        fake_db = {"backfill_runs": MagicMock()}
        fake_db["backfill_runs"].find_one.return_value = {
            "_id": "7d-backfill",
            "total_messages": 201600,
        }
        fake_client = MagicMock()
        fake_client.__getitem__.return_value = fake_db

        with patch("pymongo.MongoClient", return_value=fake_client), patch.dict(
            "os.environ", {"FORCE_BACKFILL": "false"}, clear=False
        ):
            result = dag_mod.task_ensure_backfill_data()

        self.assertEqual(result["status"], "skipped_existing")
        self.assertEqual(result["total_messages"], 201600)

    def test_etl_task_recovers_on_retry_after_transient_error(self) -> None:
        dag_mod = _load_dag_module_with_stub_airflow()
        max_retries = int(dag_mod.default_args["retries"])
        call_count = 0

        def flaky_etl(*, run_id: str | None = None) -> dict[str, object]:
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                raise RuntimeError("Transient database connection drop")
            return {"run_id": run_id or "retry-ok", "fact_rows_upserted": 8391}

        with patch("bus_pipeline.etl.run_etl_pipeline", side_effect=flaky_etl):
            last_error: Exception | None = None
            outcome: dict[str, object] | None = None
            for attempt in range(1, max_retries + 2):
                try:
                    outcome = dag_mod.task_run_pandas_etl(dag_run=None)
                    break
                except RuntimeError as exc:
                    last_error = exc

        self.assertIsNotNone(last_error)
        self.assertIsNotNone(outcome)
        assert outcome is not None
        self.assertEqual(call_count, 2)
        self.assertEqual(outcome["fact_rows_upserted"], 8391)


if __name__ == "__main__":
    unittest.main()
