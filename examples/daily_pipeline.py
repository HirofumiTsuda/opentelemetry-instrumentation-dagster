"""A small pipeline with no dagster_otel and no opentelemetry import at all.

It is what the GIF in the README shows. Run it under the launcher, with Jaeger from
`docker compose up -d`:

    OTEL_SERVICE_NAME=daily_pipeline \\
    OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4317 \\
    OTEL_PYTHON_ID_GENERATOR=dagster_otel \\
    opentelemetry-instrument dagster job execute -f examples/daily_pipeline.py -j daily_job
"""

import time

import dagster as dg


@dg.asset
def raw_orders() -> list[int]:
    time.sleep(0.5)
    return [1, 2, 3]


@dg.asset
def raw_customers() -> list[int]:
    time.sleep(0.3)
    return [10, 20]


@dg.asset
def cleaned_orders(raw_orders: list[int]) -> list[int]:
    time.sleep(0.7)
    return raw_orders


@dg.asset
def customer_dim(raw_customers: list[int]) -> list[int]:
    time.sleep(0.4)
    return raw_customers


@dg.asset
def daily_summary(cleaned_orders: list[int], customer_dim: list[int]) -> int:
    time.sleep(0.9)
    return len(cleaned_orders) + len(customer_dim)


@dg.asset_check(asset=daily_summary)
def summary_is_positive(daily_summary: int) -> dg.AssetCheckResult:
    time.sleep(0.2)
    return dg.AssetCheckResult(passed=daily_summary > 0)


defs = dg.Definitions(
    assets=[raw_orders, raw_customers, cleaned_orders, customer_dim, daily_summary],
    asset_checks=[summary_is_positive],
    jobs=[dg.define_asset_job("daily_job", selection="*")],
)
