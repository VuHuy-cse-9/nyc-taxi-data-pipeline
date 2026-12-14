import unittest
from types import SimpleNamespace
from unittest.mock import Mock, patch

from provision_dashboard import (
    build_chart_definitions,
    build_dashboard_layout,
    build_dashboard_metadata,
    build_online_chart_definitions,
    build_trino_uri,
    get_or_create_database,
)


class GetOrCreateDatabaseTests(unittest.TestCase):
    @patch("provision_dashboard.db.session")
    def test_returns_existing_database_record(self, session):
        existing_database = object()
        query = session.query.return_value
        query.filter_by.return_value.one_or_none.return_value = existing_database
        database_model = Mock()

        result = get_or_create_database(database_model, "Trino Query Engine")

        self.assertIs(result, existing_database)
        session.query.assert_called_once_with(database_model)
        query.filter_by.assert_called_once_with(
            database_name="Trino Query Engine"
        )
        database_model.assert_not_called()
        session.add.assert_not_called()

    @patch("provision_dashboard.db.session")
    def test_creates_database_record_when_missing(self, session):
        query = session.query.return_value
        query.filter_by.return_value.one_or_none.return_value = None
        database_model = Mock()
        new_database = object()
        database_model.return_value = new_database

        result = get_or_create_database(database_model, "Trino Query Engine")

        self.assertIs(result, new_database)
        session.query.assert_called_once_with(database_model)
        query.filter_by.assert_called_once_with(
            database_name="Trino Query Engine"
        )
        database_model.assert_called_once_with(
            database_name="Trino Query Engine"
        )
        session.add.assert_called_once_with(new_database)


class TrinoConnectionTests(unittest.TestCase):
    @patch.dict(
        "os.environ",
        {
            "TRINO_USERNAME": "superset",
            "TRINO_HOST": "trino",
            "TRINO_PORT": "8080",
            "TRINO_CATALOG": "datamart",
        },
        clear=True,
    )
    def test_connection_uri_targets_trino_datamart_catalog(self):
        self.assertEqual(
            build_trino_uri(), "trino://superset@trino:8080/datamart/public"
        )

    def test_online_dataset_query_uses_trino_compatible_sql(self):
        from provision_dashboard import ONLINE_FEATURE_SQL

        self.assertIn("datamart.public.online_feature", ONLINE_FEATURE_SQL)
        self.assertIn("row_number() OVER", ONLINE_FEATURE_SQL)
        self.assertNotIn("DISTINCT ON", ONLINE_FEATURE_SQL)
        self.assertNotIn("ctid", ONLINE_FEATURE_SQL)


class DashboardDefinitionTests(unittest.TestCase):
    def test_builds_ten_charts_in_dashboard_order(self):
        definitions = build_chart_definitions(dataset_id=42)

        self.assertEqual(
            [definition["title"] for definition in definitions],
            [
                "Total trips",
                "Total fare revenue",
                "Average fare per trip",
                "Average trip miles",
                "Average trip duration",
                "Total tip revenue",
                "Monthly trips and fare revenue",
                "Trips by taxi type",
                "Top pickup zones by trips",
                "Top pickup zones by fare revenue",
            ],
        )
        self.assertTrue(
            all(
                definition["params"]["datasource"] == "42__table"
                for definition in definitions
            )
        )

    def test_bar_charts_use_superset_six_registered_visualization(self):
        definitions = build_chart_definitions(dataset_id=42)

        self.assertEqual(
            [
                definition["viz_type"]
                for definition in definitions
                if definition["title"]
                in {
                    "Trips by taxi type",
                    "Top pickup zones by trips",
                    "Top pickup zones by fare revenue",
                }
            ],
            ["echarts_timeseries_bar"] * 3,
        )

    def test_builds_live_online_feature_charts(self):
        definitions = build_online_chart_definitions(dataset_id=24)

        self.assertEqual(
            definitions[0]["params"]["metric"]["sqlExpression"],
            "date_diff('second', with_timezone(MAX(window_end), 'UTC'), CURRENT_TIMESTAMP)",
        )
        self.assertEqual(
            [definition["title"] for definition in definitions],
            [
                "Live feature freshness (seconds)",
                "Live demand by pickup zone",
                "Live fleet composition by taxi type",
                "Live net vehicle flow by taxi type",
                "Live online feature snapshot",
            ],
        )
        self.assertTrue(
            all(
                definition["params"]["datasource"] == "24__table"
                and definition["dataset_name"] == "team_a_online_features_latest"
                for definition in definitions
            )
        )

    def test_online_layout_adds_chart_rows_and_a_full_width_snapshot(self):
        charts = [SimpleNamespace(id=chart_id, viz_type="echarts_bar") for chart_id in range(14)]
        charts.append(SimpleNamespace(id=14, viz_type="table"))

        layout = build_dashboard_layout(charts)

        row_ids = layout["GRID_ID"]["children"]
        self.assertEqual(
            [len(layout[row_id]["children"]) for row_id in row_ids],
            [6, 2, 2, 4, 1],
        )
        snapshot = layout["ROW-5"]["children"][0]
        self.assertEqual(layout[snapshot]["meta"]["width"], 12)
        self.assertEqual(layout[snapshot]["meta"]["height"], 80)

    def test_online_dashboard_filter_and_refresh_metadata(self):
        dataset = SimpleNamespace(uuid="offline-dataset")
        online_dataset = SimpleNamespace(uuid="online-dataset")
        charts = [SimpleNamespace(id=chart_id) for chart_id in range(1, 11)]
        online_charts = [SimpleNamespace(id=chart_id) for chart_id in range(11, 16)]

        metadata = build_dashboard_metadata(
            dataset, charts, online_dataset=online_dataset, online_charts=online_charts
        )

        filters = metadata["native_filter_configuration"]
        self.assertEqual(metadata["refresh_frequency"], 60)
        self.assertEqual(metadata["timed_refresh_immune_slices"], list(range(1, 11)))
        self.assertEqual(filters[0]["chartsInScope"], list(range(1, 11)))
        self.assertEqual(
            [target["datasetUuid"] for target in filters[1]["targets"]],
            ["offline-dataset", "online-dataset"],
        )
        self.assertEqual(filters[1]["chartsInScope"], list(range(1, 16)))

    def test_dashboard_layout_groups_charts_into_three_rows(self):
        charts = [SimpleNamespace(id=chart_id) for chart_id in range(10)]

        layout = build_dashboard_layout(charts)

        row_ids = layout["GRID_ID"]["children"]
        self.assertEqual(row_ids, ["ROW-1", "ROW-2", "ROW-3"])
        self.assertEqual(
            [len(layout[row_id]["children"]) for row_id in row_ids],
            [6, 2, 2],
        )
        self.assertTrue(
            all(
                layout[row_id]["meta"]["background"] == "BACKGROUND_TRANSPARENT"
                for row_id in row_ids
            )
        )


if __name__ == "__main__":
    unittest.main()
