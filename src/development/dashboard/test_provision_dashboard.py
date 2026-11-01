import unittest
from types import SimpleNamespace
from unittest.mock import Mock, patch

from provision_dashboard import (
    build_chart_definitions,
    build_dashboard_layout,
    get_or_create_database,
)


class GetOrCreateDatabaseTests(unittest.TestCase):
    @patch("provision_dashboard.db.session")
    def test_returns_existing_database_record(self, session):
        existing_database = object()
        query = session.query.return_value
        query.filter_by.return_value.one_or_none.return_value = existing_database
        database_model = Mock()

        result = get_or_create_database(database_model, "NYC Taxi Datamart")

        self.assertIs(result, existing_database)
        session.query.assert_called_once_with(database_model)
        query.filter_by.assert_called_once_with(
            database_name="NYC Taxi Datamart"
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
