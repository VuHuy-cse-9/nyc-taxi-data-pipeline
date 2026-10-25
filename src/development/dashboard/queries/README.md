# Trino queries for Superset

These SQL files are ready to paste into **SQL Lab** after choosing the
`Trino Query Engine` database connection. They cover the preprocessed taxi
sources in `dwh`, validated source data in `silver`, and the dashboard mart in
`datamart`.

| File | Source | Purpose |
| --- | --- | --- |
| `01_yellow_taxi_monthly.sql` | `dwh.nyc_taxi.yellow_taxi` | Yellow Taxi monthly trip and fare summary |
| `02_green_taxi_monthly.sql` | `dwh.nyc_taxi.green_taxi` | Green Taxi monthly trip and fare summary |
| `03_fhvhv_monthly.sql` | `dwh.nyc_taxi.fhv_taxi` | FHVHV monthly trip, fare, and tip summary |
| `04_validated_sources_comparison.sql` | `silver.nyc_taxi` | Compare all three validated sources |
| `05_dashboard_metrics.sql` | `datamart.public.team_a_monitoring_dashboard` | Dashboard KPIs by month and taxi type |
| `06_pickup_zone_performance.sql` | `datamart.public.team_a_monitoring_dashboard` | Top pickup zones by trips and revenue |

The queries use the last 12 months for the detailed source summaries. The
preprocessed FHVHV source calls its table `fhv_taxi`; the validated and
dashboard layers use the `fhvhv` name. The validated comparison uses the
shared normalized columns, including `tip_amount` for FHVHV.
