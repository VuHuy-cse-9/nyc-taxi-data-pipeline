"""Create the NYC Taxi datamart connection, dataset, charts, and dashboard."""

from __future__ import annotations

import json
import os
import uuid

from sqlalchemy.engine import URL

from superset import db
from superset.app import create_app


DASHBOARD_TITLE = "NYC Taxi Monthly Operations"
DASHBOARD_SLUG = "nyc-taxi-monthly-operations"
DATASET_NAME = "team_a_monitoring_dashboard"


def ensure_admin(app):
    security_manager = app.appbuilder.sm
    username = os.environ["SUPERSET_ADMIN_USERNAME"]
    user = security_manager.find_user(username=username)
    if user:
        return user
    role = security_manager.find_role("Admin")
    return security_manager.add_user(
        username=username,
        first_name="Superset",
        last_name="Admin",
        email="superset-admin@localhost",
        role=role,
        password=os.environ["SUPERSET_ADMIN_PASSWORD"],
    )


def metric(label, expression=None, column=None, aggregate=None, sql=None):
    if sql:
        return {"expressionType": "SQL", "sqlExpression": sql, "label": label}
    return {
        "aggregate": aggregate,
        "column": {"column_name": column, "type": expression},
        "expressionType": "SIMPLE",
        "label": label,
    }


def chart_params(dataset_id, viz_type, **kwargs):
    return {
        "datasource": f"{dataset_id}__table",
        "viz_type": viz_type,
        "time_range": "No filter",
        "granularity_sqla": "report_month",
        "row_limit": 1000,
        **kwargs,
    }


def main():
    app = create_app()
    with app.app_context():
        from superset.connectors.sqla.models import SqlaTable
        from superset.charts.schemas import ChartDataQueryContextSchema
        from superset.common.chart_data import ChartDataResultFormat, ChartDataResultType
        from superset.common.query_context_factory import QueryContextFactory
        from superset.models.core import Database
        from superset.models.dashboard import Dashboard
        from superset.models.slice import Slice

        admin = ensure_admin(app)

        uri = URL.create(
            "postgresql+psycopg2",
            username=os.environ["DATAMART_USER"],
            password=os.environ["DATAMART_PASSWORD"],
            host=os.environ["DATAMART_HOST"],
            port=int(os.environ["DATAMART_PORT"]),
            database=os.environ["DATAMART_DB"],
        ).render_as_string(hide_password=False)

        database = (
            db.session.query(Database)
            .filter_by(database_name="NYC Taxi Datamart")
            .one_or_none()
        )
        if database is None:
            database = Database(database_name="NYC Taxi Datamart")
        database.sqlalchemy_uri = uri
        database.expose_in_sqllab = True
        database.allow_run_async = False
        database.allow_dml = False
        db.session.add(database)
        db.session.commit()

        trino_database = (
            db.session.query(Database)
            .filter_by(database_name="Trino Query Engine")
            .one_or_none()
        )
        if trino_database is None:
            trino_database = Database(database_name="Trino Query Engine")
        trino_database.sqlalchemy_uri = URL.create(
            "trino",
            username=os.environ["TRINO_USERNAME"],
            host=os.environ["TRINO_HOST"],
            port=int(os.environ["TRINO_PORT"]),
        ).render_as_string(hide_password=False)
        trino_database.expose_in_sqllab = True
        trino_database.allow_run_async = False
        trino_database.allow_dml = False
        db.session.add(trino_database)
        db.session.commit()

        dataset = (
            db.session.query(SqlaTable)
            .filter_by(
                database_id=database.id,
                schema="public",
                table_name=DATASET_NAME,
            )
            .one_or_none()
        )
        if dataset is None:
            dataset = SqlaTable(
                database=database,
                schema="public",
                table_name=DATASET_NAME,
                owners=[admin],
            )
            db.session.add(dataset)
            db.session.commit()
        dataset.fetch_metadata()
        db.session.commit()

        dataset_id = dataset.id
        definitions = [
            (
                "Total trips",
                "big_number_total",
                chart_params(
                    dataset_id,
                    "big_number_total",
                    metric=metric("Total trips", "BIGINT", "total_trips", "SUM"),
                    subheader="Across selected months and taxi types",
                    show_trend_line=False,
                ),
            ),
            (
                "Total fare revenue",
                "big_number_total",
                chart_params(
                    dataset_id,
                    "big_number_total",
                    metric=metric(
                        "Total fare revenue", "NUMERIC", "total_revenue", "SUM"
                    ),
                    subheader="Base fare revenue",
                    y_axis_format="$,.2f",
                ),
            ),
            (
                "Average fare per trip",
                "big_number_total",
                chart_params(
                    dataset_id,
                    "big_number_total",
                    metric=metric(
                        "Average fare per trip",
                        sql="SUM(total_revenue) / NULLIF(SUM(total_trips), 0)",
                    ),
                    subheader="Trip weighted",
                    y_axis_format="$,.2f",
                ),
            ),
            (
                "Average trip miles",
                "big_number_total",
                chart_params(
                    dataset_id,
                    "big_number_total",
                    metric=metric(
                        "Average trip miles",
                        sql=(
                            "SUM(average_trip_miles * total_trips) / "
                            "NULLIF(SUM(CASE WHEN average_trip_miles IS NOT NULL "
                            "THEN total_trips ELSE 0 END), 0)"
                        ),
                    ),
                    subheader="Trip weighted",
                    y_axis_format=",.2f",
                ),
            ),
            (
                "Average trip duration",
                "big_number_total",
                chart_params(
                    dataset_id,
                    "big_number_total",
                    metric=metric(
                        "Average trip duration (minutes)",
                        sql=(
                            "SUM(average_trip_duration_minutes * total_trips) / "
                            "NULLIF(SUM(CASE WHEN average_trip_duration_minutes IS NOT NULL "
                            "THEN total_trips ELSE 0 END), 0)"
                        ),
                    ),
                    subheader="Trip weighted, minutes",
                    y_axis_format=",.2f",
                ),
            ),
            (
                "Total tip revenue",
                "big_number_total",
                chart_params(
                    dataset_id,
                    "big_number_total",
                    metric=metric(
                        "Total tip revenue", sql="COALESCE(SUM(total_tip_revenue), 0)"
                    ),
                    subheader="Null source tips display as zero",
                    y_axis_format="$,.2f",
                ),
            ),
            (
                "Monthly trips and fare revenue",
                "echarts_timeseries_line",
                chart_params(
                    dataset_id,
                    "echarts_timeseries_line",
                    metrics=[
                        metric("Total trips", "BIGINT", "total_trips", "SUM"),
                        metric(
                            "Total fare revenue", "NUMERIC", "total_revenue", "SUM"
                        ),
                    ],
                    groupby=["taxi_type"],
                    x_axis="report_month",
                    show_legend=True,
                    show_markers=True,
                    y_axis_format="SMART_NUMBER",
                ),
            ),
            (
                "Trips by taxi type",
                "echarts_bar",
                chart_params(
                    dataset_id,
                    "echarts_bar",
                    metrics=[metric("Total trips", "BIGINT", "total_trips", "SUM")],
                    groupby=["taxi_type"],
                    orientation="horizontal",
                    show_legend=False,
                    y_axis_format="SMART_NUMBER",
                ),
            ),
            (
                "Top pickup zones by trips",
                "echarts_bar",
                chart_params(
                    dataset_id,
                    "echarts_bar",
                    metrics=[metric("Total trips", "BIGINT", "total_trips", "SUM")],
                    groupby=["pickup_location_id"],
                    orientation="horizontal",
                    order_desc=True,
                    order_by_cols=["Total trips"],
                    row_limit=15,
                    show_legend=False,
                    y_axis_format="SMART_NUMBER",
                ),
            ),
            (
                "Top pickup zones by fare revenue",
                "echarts_bar",
                chart_params(
                    dataset_id,
                    "echarts_bar",
                    metrics=[
                        metric("Total fare revenue", "NUMERIC", "total_revenue", "SUM")
                    ],
                    groupby=["pickup_location_id"],
                    orientation="horizontal",
                    order_desc=True,
                    order_by_cols=["Total fare revenue"],
                    row_limit=15,
                    show_legend=False,
                    y_axis_format="$,.2f",
                ),
            ),
        ]

        charts = []
        for title, viz_type, params in definitions:
            chart = (
                db.session.query(Slice)
                .filter_by(slice_name=title)
                .one_or_none()
            )
            if chart is None:
                chart = Slice(
                    slice_name=title,
                    datasource_id=dataset_id,
                    datasource_type="table",
                    datasource_name=DATASET_NAME,
                    viz_type=viz_type,
                    created_by=admin,
                )
            chart.datasource_id = dataset_id
            chart.datasource_type = "table"
            chart.datasource_name = DATASET_NAME
            chart.viz_type = viz_type
            chart.params = json.dumps(params)
            query_metrics = params.get("metrics") or [params.get("metric")]
            query_metrics = [item for item in query_metrics if item]
            query = {
                "columns": params.get("groupby", []),
                "metrics": query_metrics,
                "filters": [],
                "extras": {
                    "time_grain_sqla": params.get("time_grain_sqla"),
                    "having": "",
                    "where": "",
                },
                "row_limit": params.get("row_limit", 1000),
                "time_range": params.get("time_range", "No filter"),
                "is_timeseries": viz_type == "echarts_timeseries_line",
            }
            if viz_type == "echarts_timeseries_line":
                query["granularity"] = "report_month"
            if params.get("order_desc"):
                query["order_desc"] = True
            query_context = QueryContextFactory().create(
                datasource={"id": dataset_id, "type": "table"},
                queries=[query],
                form_data=params,
                result_type=ChartDataResultType.FULL,
                result_format=ChartDataResultFormat.JSON,
            )
            serialized_context = ChartDataQueryContextSchema().dump(query_context)
            for serialized_query in serialized_context["queries"]:
                serialized_query.pop("datasource", None)
            chart.query_context = json.dumps(serialized_context)
            chart.created_by = admin
            chart.last_saved_by = admin
            db.session.add(chart)
            db.session.flush()
            charts.append(chart)

        db.session.commit()

        chart_rows = [charts[:6], charts[6:8], charts[8:]]
        position = {
            "ROOT_ID": {
                "type": "ROOT",
                "id": "ROOT_ID",
                "children": ["GRID_ID"],
                "parents": [],
            },
            "GRID_ID": {
                "type": "GRID",
                "id": "GRID_ID",
                "children": [],
                "parents": ["ROOT_ID"],
            },
        }
        for row_index, row_charts in enumerate(chart_rows, start=1):
            row_id = f"ROW-{row_index}"
            position["GRID_ID"]["children"].append(row_id)
            position[row_id] = {
                "type": "ROW",
                "id": row_id,
                "children": [],
                "parents": ["ROOT_ID", "GRID_ID"],
            }
            for chart in row_charts:
                component_id = f"CHART-{chart.id}"
                position[row_id]["children"].append(component_id)
                position[component_id] = {
                    "type": "CHART",
                    "id": component_id,
                    "children": [],
                    "parents": ["ROOT_ID", "GRID_ID", row_id],
                    "meta": {
                        "chartId": chart.id,
                        "width": max(2, 12 // len(row_charts)),
                        "height": 50,
                    },
                }

        dashboard = (
            db.session.query(Dashboard).filter_by(slug=DASHBOARD_SLUG).one_or_none()
        )
        if dashboard is None:
            dashboard = Dashboard(
                dashboard_title=DASHBOARD_TITLE,
                slug=DASHBOARD_SLUG,
                created_by=admin,
            )
        dashboard.dashboard_title = DASHBOARD_TITLE
        dashboard.position_json = json.dumps(position)
        dashboard.json_metadata = json.dumps(
            {
                "timed_refresh_immune_slices": [],
                "expanded_slices": {},
                "refresh_frequency": 0,
                "default_filters": "{}",
                "color_scheme": "supersetColors",
                "label_colors": {},
                "native_filter_configuration": [
                    {
                        "id": "NATIVE_FILTER_REPORT_MONTH",
                        "controlValues": {
                            "defaultToFirstItem": False,
                            "enableEmptyFilter": False,
                            "inverseSelection": False,
                            "multiSelect": True,
                            "searchAllOptions": False,
                        },
                        "name": "Report month",
                        "filterType": "filter_select",
                        "targets": [
                            {
                                "column": {"name": "report_month"},
                                "datasetUuid": str(dataset.uuid),
                            }
                        ],
                        "defaultDataMask": {
                            "extraFormData": {},
                            "filterState": {},
                            "ownState": {},
                        },
                        "cascadeParentIds": [],
                        "scope": {"rootPath": ["ROOT_ID"], "excluded": []},
                        "type": "NATIVE_FILTER",
                        "description": "",
                        "chartsInScope": [chart.id for chart in charts],
                    },
                    {
                        "id": "NATIVE_FILTER_TAXI_TYPE",
                        "controlValues": {
                            "defaultToFirstItem": False,
                            "enableEmptyFilter": False,
                            "inverseSelection": False,
                            "multiSelect": True,
                            "searchAllOptions": True,
                        },
                        "name": "Taxi type",
                        "filterType": "filter_select",
                        "targets": [
                            {
                                "column": {"name": "taxi_type"},
                                "datasetUuid": str(dataset.uuid),
                            }
                        ],
                        "defaultDataMask": {
                            "extraFormData": {},
                            "filterState": {},
                            "ownState": {},
                        },
                        "cascadeParentIds": [],
                        "scope": {"rootPath": ["ROOT_ID"], "excluded": []},
                        "type": "NATIVE_FILTER",
                        "description": "",
                        "chartsInScope": [chart.id for chart in charts],
                    },
                ],
            }
        )
        dashboard.published = True
        dashboard.owners = [admin]
        dashboard.slices = charts
        if not dashboard.uuid:
            dashboard.uuid = str(uuid.uuid5(uuid.NAMESPACE_URL, DASHBOARD_SLUG))
        db.session.add(dashboard)
        db.session.commit()

        print(
            f"Provisioned {DASHBOARD_TITLE}: dataset={dataset_id}, "
            f"charts={len(charts)}, dashboard_slug={DASHBOARD_SLUG}"
        )


if __name__ == "__main__":
    main()
