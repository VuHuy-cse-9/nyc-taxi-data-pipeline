from datetime import datetime, timezone
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import Mock, patch

try:
    from offline_pipeline.orchestrator.dags.kubernetes import team_a_dashboard_pod_dag as dashboard
except ModuleNotFoundError as error:
    if not error.name.startswith(("airflow", "kubernetes", "requests")):
        raise
    dashboard = None


class TestMonthlyValidationSensor(TestCase):
    @staticmethod
    def response(payload=None, status=200):
        response = Mock(status_code=status)
        response.json.return_value = payload
        return response

    def setUp(self):
        if dashboard is None:
            self.skipTest("Requires the Kubernetes Airflow runtime")
        self.sensor = dashboard.dag.get_task("wait_for_yellow_silver")
        self.context = {"data_interval_start": datetime(2026, 10, 1, 10, tzinfo=timezone.utc)}

        connection = SimpleNamespace(host="http://airflow:8080", login="reader", password="test")
        connection_patch = patch.object(dashboard.Connection, "get", return_value=connection)
        connection_patch.start()
        self.addCleanup(connection_patch.stop)

        session_patch = patch.object(dashboard.requests, "Session")
        self.session = session_patch.start().return_value.__enter__.return_value
        self.addCleanup(session_patch.stop)
        self.session.post.return_value.json.return_value = {"access_token": "token"}

    def test_month_match_can_come_from_a_later_page(self):
        self.session.get.side_effect = [
            self.response({
                "dag_runs": [{
                    "dag_run_id": "wrong-month",
                    "data_interval_start": "2026-11-01T00:00:00Z",
                }],
                "total_entries": 2,
            }),
            self.response({
                "dag_runs": [{
                    "dag_run_id": "manual__2026-12-13T10:03:43+00:00",
                    "data_interval_start": "2026-10-27T10:03:35Z",
                }],
                "total_entries": 2,
            }),
            self.response({"state": "success"}),
        ]

        self.assertTrue(self.sensor.poke(self.context))
        self.assertEqual(self.session.get.call_count, 3)
        self.assertIn(
            "manual__2026-12-13T10%3A03%3A43%2B00%3A00",
            self.session.get.call_args.args[0],
        )

    def test_waits_when_no_validation_succeeded(self):
        runs = [
            {"dag_run_id": run_id, "data_interval_start": "2026-10-01T00:00:00Z"}
            for run_id in ("missing", "failed", "skipped")
        ]
        self.session.get.side_effect = [
            self.response({"dag_runs": runs, "total_entries": len(runs)}),
            self.response(status=404),
            self.response({"state": "failed"}),
            self.response({"state": "skipped"}),
        ]

        self.assertFalse(self.sensor.poke(self.context))
