"""Source-frequency DAGs and a readiness-driven, serialized publisher."""
import hashlib
import os
from datetime import timedelta

import pendulum
from airflow import DAG, Dataset
from airflow.exceptions import AirflowException
from airflow.operators.python import PythonOperator, ShortCircuitOperator
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
from airflow.providers.google.cloud.operators.cloud_run import CloudRunExecuteJobOperator
from airflow.providers.google.cloud.operators.dataproc import DataprocCreateBatchOperator
from airflow.sensors.base import BaseSensorOperator
from airflow.timetables.datasets import DatasetOrTimeSchedule
from airflow.timetables.trigger import CronTriggerTimetable
from airflow.utils.trigger_rule import TriggerRule

from services.common import ObjectStore, log
from services.warehouse import prepare_plan, publish_plan, release_writer

PROJECT = os.getenv("GCP_PROJECT", "set-by-deployment")
REGION = os.getenv("GCP_REGION", "us-central1")
RAW = os.getenv("RAW_BUCKET", "set-by-deployment")
CONTROL = os.getenv("CONTROL_BUCKET", "set-by-deployment")
ASSETS = os.getenv("ASSET_BUCKET", "set-by-deployment")
NETWORK = os.getenv("SPARK_SUBNET", "set-by-deployment")
SPARK_SA = os.getenv("SPARK_SA", "set-by-deployment")
START = pendulum.datetime(2026, 12, 1, tz="UTC")
ORDERS = Dataset("x-commerce://orders/ready")
DAILY = Dataset("x-commerce://daily-files/ready")
WEEKLY = Dataset("x-commerce://weekly-products/ready")


def correlation(dag_run):
    value = f"{dag_run.dag_id}:{dag_run.run_id}"
    return "r" + hashlib.sha256(value.encode()).hexdigest()[:20]


def failure(context):
    import requests

    ti = context["ti"]
    run_id = correlation(context["dag_run"])
    exception = context.get("exception")
    error = str(exception).splitlines()[0][:350] if exception else "Task failed"
    log("task_failed", run_id, severity="ERROR", dag=ti.dag_id, task=ti.task_id,
        logical_date=str(context["logical_date"]), detail=error, log_url=ti.log_url)
    if ti.task_id == "spark":
        raw = ObjectStore(CONTROL)
        result = f"plans/{run_id}/result.json"
        if raw.exists(result) and not raw.read_json(result)["passed"]:
            log("quality_alert", run_id, severity="ERROR", stage="spark", dag=ti.dag_id,
                task=ti.task_id, logical_date=str(context["logical_date"]), log_url=ti.log_url)
    # An email Monitoring policy receives the task_failed log event regardless of webhook use.
    webhook_secret = os.getenv("AIRFLOW_ALERT_WEBHOOK")
    if webhook_secret:
        requests.post(webhook_secret, json={"text": f"{ti.dag_id}/{ti.task_id} {ti.log_url}\n{error}"},
                      timeout=10).raise_for_status()


DEFAULTS = {
    "retries": 2, "retry_delay": timedelta(minutes=1), "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=5), "execution_timeout": timedelta(minutes=45),
    "on_failure_callback": failure,
}
MACROS = {"correlation": correlation}
WINDOW_START = "{{ data_interval_start.isoformat() }}"
WINDOW_END = "{{ data_interval_end.isoformat() }}"
RUN_KEY = "{{ correlation(dag_run) }}"


def cloud_job(task, name, arguments, **options):
    return CloudRunExecuteJobOperator(
        task_id=task, project_id=PROJECT, region=REGION, job_name=name,
        overrides={"container_overrides": [{"name": "worker", "args": arguments}]},
        **options,
    )


with DAG("commerce_orders_hourly", start_date=START, schedule="0 * * * *", catchup=False,
         max_active_runs=1, default_args=DEFAULTS, user_defined_macros=MACROS) as hourly:
    capture = cloud_job("generate_hour", "file-generator",
                        ["-m", "services.generator", "live", "--start", WINDOW_START, "--end", WINDOW_END])
    extract = cloud_job("extract_orders", "orders-extractor",
                        ["-m", "services.extractor", "--start", WINDOW_START, "--end", WINDOW_END, "--run-id", RUN_KEY],
                        outlets=[ORDERS])
    capture >> extract


class ReadyFilesSensor(BaseSensorOperator):
    template_fields = ("business_date",)

    def __init__(self, business_date, kinds, cutoff, **kwargs):
        super().__init__(mode="reschedule", poke_interval=180, timeout=17000, **kwargs)
        self.business_date = business_date
        self.kinds = kinds
        self.cutoff = cutoff

    def poke(self, context):
        raw = ObjectStore(RAW)
        missing = [kind for kind in self.kinds if not any(
            path.endswith("/_SUCCESS.json") for path in raw.names(f"landing/{kind}/date={self.business_date}/")
        )]
        cutoff = pendulum.parse(self.business_date, tz="UTC").add(days=1 if "items" in self.kinds else 0)
        cutoff = cutoff.replace(hour=self.cutoff)
        if missing and pendulum.now("UTC") < cutoff:
            return False
        if missing:
            log("file_cutoff", correlation(context["dag_run"]), severity="WARNING",
                date=self.business_date, sources=missing)
        return True


with DAG("commerce_files_daily", start_date=START,
         schedule=CronTriggerTimetable("5 2 * * *", timezone="UTC"), catchup=False,
         max_active_runs=1, default_args=DEFAULTS) as daily:
    ReadyFilesSensor(task_id="wait_for_daily_files", business_date="{{ logical_date.subtract(days=1).to_date_string() }}",
                     kinds=["items", "customers", "fx"], cutoff=6, outlets=[DAILY])


with DAG("commerce_catalog_weekly", start_date=START,
         schedule=CronTriggerTimetable("5 2 * * SUN", timezone="UTC"), catchup=False,
         max_active_runs=1, default_args=DEFAULTS) as catalog:
    ReadyFilesSensor(task_id="wait_for_catalog", business_date="{{ logical_date.to_date_string() }}",
                     kinds=["products"], cutoff=4, outlets=[WEEKLY])


def plan_writer(dag_run):
    return bool(prepare_plan(correlation(dag_run), dag_run.conf))


def give_up(dag_run):
    release_writer(correlation(dag_run))


def propagate_failure():
    raise AirflowException("A publication task failed. The committed version is unchanged.")


with DAG("commerce_publish", start_date=START,
         schedule=DatasetOrTimeSchedule(timetable=CronTriggerTimetable("*/15 * * * *", timezone="UTC"),
                                        datasets=ORDERS | DAILY | WEEKLY),
         catchup=False, max_active_runs=1, default_args=DEFAULTS, user_defined_macros=MACROS) as publisher:
    plan = ShortCircuitOperator(task_id="select_ready_sources", python_callable=plan_writer,
                                ignore_downstream_trigger_rules=False)
    batch = DataprocCreateBatchOperator(
        task_id="spark", project_id=PROJECT, region=REGION, batch_id="commerce-" + RUN_KEY + "-{{ ti.try_number }}",
        batch={
            "pyspark_batch": {
                "main_python_file_uri": f"gs://{ASSETS}/spark-run.py",
                "python_file_uris": [f"gs://{ASSETS}/spark-package.zip"],
                "args": [CONTROL, "plans/" + RUN_KEY + "/plan.json"],
            },
            "runtime_config": {"version": "2.2", "properties": {
                "spark.sql.adaptive.enabled": "true",
                "spark.sql.adaptive.advisoryPartitionSizeInBytes": "67108864",
                "spark.sql.shuffle.partitions": "32",
                "spark.sql.parquet.outputTimestampType": "TIMESTAMP_MICROS",
                "spark.dynamicAllocation.maxExecutors": "4",
            }},
            "environment_config": {"execution_config": {
                "service_account": SPARK_SA, "subnetwork_uri": NETWORK,
                "staging_bucket": ASSETS, "ttl": {"seconds": 2400},
            }},
            "labels": {"pipeline": "commerce", "run_id": RUN_KEY},
        },
        deferrable=True,
    )

    def commit(dag_run):
        publish_plan(correlation(dag_run))

    publish = PythonOperator(task_id="publish_transaction", python_callable=commit)
    release = PythonOperator(task_id="release_writer", python_callable=give_up, trigger_rule=TriggerRule.ALL_DONE)
    watcher = PythonOperator(task_id="track_failure", python_callable=propagate_failure,
                             trigger_rule=TriggerRule.ONE_FAILED, retries=0)
    plan >> batch >> publish
    publish >> release
    [plan, batch, publish, release] >> watcher


def backfill_specs(dag_run):
    from services.extractor import logical_windows

    conf = dag_run.conf or {}
    if not conf.get("start") or not conf.get("end"):
        raise ValueError("Backfill needs start and exclusive end ISO timestamps")
    return [{
        "container_overrides": [{"name": "worker", "args": [
            "-m", "services.extractor", "--start", start, "--end", end, "--run-id",
            f"{correlation(dag_run)}-{index}", *(["--refresh"] if conf.get("refresh") else []),
        ]}]
    } for index, (start, end) in enumerate(logical_windows(conf["start"], conf["end"], hours=int(conf.get("hours", 24))))]


with DAG("commerce_backfill", start_date=START, schedule=None, catchup=False,
         max_active_runs=1, default_args=DEFAULTS, user_defined_macros=MACROS) as backfill:
    windows = PythonOperator(task_id="split_windows", python_callable=backfill_specs)
    CloudRunExecuteJobOperator.partial(task_id="extract_windows", project_id=PROJECT, region=REGION,
                                      job_name="orders-extractor", max_active_tis_per_dag=4,
                                      outlets=[ORDERS]).expand(overrides=windows.output)


def inspect_freshness(ti, dag_run):
    rows = ti.xcom_pull(task_ids="warehouse_watermark") or []
    # The BigQuery provider returns a job_id, so the query is retrieved using its hook client.
    from services.warehouse import client

    job = client(PROJECT).get_job(rows, location=REGION)
    for row in job.result():
        log("freshness_sample", correlation(dag_run), dataset=row.dataset, lag_minutes=row.lag_minutes)
        if row.lag_minutes > 60:
            log("freshness_breach", correlation(dag_run), severity="WARNING",
                dataset=row.dataset, lag_minutes=row.lag_minutes)


with DAG("commerce_freshness", start_date=START, schedule="*/15 * * * *", catchup=False,
         max_active_runs=1, default_args=DEFAULTS) as freshness:
    watermarks = BigQueryInsertJobOperator(
        task_id="warehouse_watermark", project_id=PROJECT, location=REGION,
        impersonation_chain=os.getenv("WAREHOUSE_SA"),
        configuration={"query": {"useLegacySql": False, "query":
            f"""SELECT 'operations' AS dataset,
            COALESCE(TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), MAX(source_end), MINUTE), 1440) AS lag_minutes
            FROM `{PROJECT}.ops.partition_status` WHERE dataset='operations'
            UNION ALL
            SELECT 'daily_sales',
            IF(COUNTIF(status='FINAL') > 0, 0, 61)
            FROM `{PROJECT}.ops.partition_status`
            WHERE dataset='daily_sales'
              AND business_date=DATE_SUB(CURRENT_DATE(), INTERVAL IF(EXTRACT(HOUR FROM CURRENT_TIMESTAMP()) >= 6, 1, 2) DAY)""",
        }},
    )
    watermarks >> PythonOperator(task_id="check_slos", python_callable=inspect_freshness)
