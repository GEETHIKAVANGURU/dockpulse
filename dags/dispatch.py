from datetime import UTC, datetime, timedelta

from airflow.sdk import dag, task


@dag(
    dag_id="dockpulse_daily",
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=2)},
    tags=["logistics", "pyspark"],
)
def dispatch():
    @task
    def fingerprint(day):
        from dockpulse import inspect_batch

        return inspect_batch(day)

    @task
    def build(day, source):
        from dockpulse import publish

        return publish(day, source)["metrics"]

    @task
    def audit(day, expected):
        from dockpulse import verify

        if verify(day)["metrics"] != expected:
            raise ValueError("Manifest metrics changed")
        return expected

    day = "{{ data_interval_start | ds }}"
    audit(day, build(day, fingerprint(day)))


dispatch()
