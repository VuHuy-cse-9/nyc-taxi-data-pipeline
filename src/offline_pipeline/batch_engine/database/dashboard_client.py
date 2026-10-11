from datetime import date

import psycopg

from configs.config import settings


DASHBOARD_SQL_PATH = "database/sql/dashboard/team_a_monitoring_dashboard.sql"


def ensure_dashboard_table_and_partition(conn, year: int, month: int) -> None:
    table_name = settings.dashboard_table
    partition_table = f"{table_name}_{year}_{month:02d}"
    start_date = date(year, month, 1)
    end_date = date(year + 1, 1, 1) if month == 12 else date(year, month + 1, 1)

    with conn.cursor() as cur:
        # All taxi DAGs share this table and may initialize the same month
        # concurrently during catchup.
        cur.execute("SELECT pg_advisory_xact_lock(%s)", (91742026,))
        with open(DASHBOARD_SQL_PATH, "r") as sql_file:
            cur.execute(sql_file.read())
        cur.execute(
            f"""
            CREATE TABLE IF NOT EXISTS {partition_table}
            PARTITION OF {table_name}
            FOR VALUES FROM ('{start_date}') TO ('{end_date}');
            """
        )
    conn.commit()


def main() -> None:
    connection_string = (
        f"host={settings.datamart_endpoint} port={settings.datamart_port} "
        f"dbname={settings.datamart_db} user={settings.datamart_user} "
        f"password={settings.datamart_password}"
    )
    with psycopg.connect(connection_string) as conn:
        ensure_dashboard_table_and_partition(
            conn, settings.ingestion_year, settings.ingestion_month
        )


if __name__ == "__main__":
    main()
