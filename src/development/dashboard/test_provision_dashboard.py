import unittest
from unittest.mock import Mock, patch

from provision_dashboard import get_or_create_database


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


if __name__ == "__main__":
    unittest.main()
