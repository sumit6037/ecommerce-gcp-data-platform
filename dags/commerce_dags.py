"""Independent source schedules, readiness-driven processing and late-file discovery."""
from __future__ import annotations

import json
import logging
import os
import urllib.request
from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.decorators import task
from airflow.exceptions import AirflowSkipException
from airflow.operators.python import PythonOperator, ShortCircuitOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.providers.google.cloud.operators.cloud_run import CloudRunExecuteJobOperator
from airflow.providers.google.cloud.operators.dataproc import DataprocCreateBatchOperator
from airflow.sensors.python import PythonSensor

from commerce.core import canonical, digest
from commerce.storage import store
from commerce.warehouse import Warehouse

PROJECT = os.environ["GOOGLE_CLOUD_PROJECT"]
REGION = os.getenv("REGION", "us-central1")
ARTIFACT = os.environ["ARTIFACT_BUCKET"]
START = pendulum.datetime(2026, 10, 1, tz="UTC")


def alert(context):
    ti = context["task_instance"]
    payload = {"text": f"Commerce failure DAG={ti.dag_id} task={ti.task_id} date={context.get('ds')} error={context.get('exception')} logs={ti.log_url}"}
    logging.error(payload["text"])
    secret_resource = os.getenv("ALERT_WEBHOOK_SECRET")
    if secret_resource:
        from google.cloud import secretmanager
        url = secretmanager.SecretManagerServiceClient().access_secret_version(request={"name": secret_resource}).payload.data.decode()
        request = urllib.request.Request(url, data=canonical(payload), headers={"Content-Type": "application/json"})
        with urllib.request.urlopen(request, timeout=10):
            pass
    else:
        # Email is a real configured Monitoring channel, backed by this ERROR event.
        from google.cloud import logging as cloud_logging
        cloud_logging.Client().logger("commerce-airflow").log_struct(payload, severity="ERROR")


DEFAULTS = {"retries": 3, "retry_delay": timedelta(seconds=30), "retry_exponential_backoff": True,
            "max_retry_delay": timedelta(minutes=5), "execution_timeout": timedelta(minutes=45),
            "on_failure_callback": alert}


def execute_job(task_id, job, args):
    return CloudRunExecuteJobOperator(task_id=task_id, project_id=PROJECT, region=REGION,
        job_name="commerce-" + job, deferrable=True,
        overrides={"container_overrides": [{"args": args,
            "env": [{"name": "AIRFLOW_RUN_ID", "value": "{{ run_id }}"}]}], "timeout": "3600s"})


def trigger(task_id, date="{{ ds }}", rule="all_success"):
    return TriggerDagRunOperator(task_id=task_id, trigger_dag_id="commerce_process",
        conf={"date": date, "source_run": "{{ run_id }}", "source_dag": "{{ dag.dag_id }}"},
        wait_for_completion=False, trigger_rule=rule)


with DAG("commerce_orders", start_date=START, schedule="0 * * * *", catchup=False,
         max_active_runs=4, default_args=DEFAULTS, tags=["commerce", "hourly"]) as orders_dag:
    extract = execute_job("extract", "extractor", ["extract", "--date", "{{ data_interval_start.isoformat() }}"])
    should_process = ShortCircuitOperator(task_id="process_unless_backfill", python_callable=lambda run_type: "backfill" not in run_type.lower(),
                                         op_kwargs={"run_type": "{{ dag_run.run_type }}"})
    extract >> should_process >> trigger("data_ready")


def has_file(source, day):
    return any(k.endswith("/_SUCCESS") for k in store("landing").list(f"{source}/date={day}/"))


def ingest(source, day):
    from commerce.ingestion import ingest_files
    return ingest_files(day, source)


with DAG("commerce_daily_files", start_date=START, schedule="0 6 * * *", catchup=False,
         max_active_runs=1, default_args=DEFAULTS, tags=["commerce", "daily"]) as daily_dag:
    ready_tasks = []
    for source in ("items", "customers", "fx"):
        # At 06:00 missing input must not prevent the provisional publication.
        sensor = PythonSensor(task_id="ready_" + source, python_callable=has_file,
                              op_kwargs={"source": source, "day": "{{ ds }}"}, mode="reschedule",
                              poke_interval=30, timeout=60, soft_fail=True, retries=0)
        load = PythonOperator(task_id="ingest_" + source, python_callable=ingest,
                              op_kwargs={"source": source, "day": "{{ ds }}"})
        sensor >> load
        ready_tasks.append(load)
    finance = trigger("publish_at_cutoff", rule="all_done")
    ready_tasks >> finance
    vault = execute_job("vault", "vault", ["vault", "--date", "{{ ds }}"])
    ready_tasks[1] >> vault

with DAG("commerce_weekly_products", start_date=START, schedule="0 6 * * 0", catchup=False,
         max_active_runs=1, default_args=DEFAULTS, tags=["commerce", "weekly"]) as product_dag:
    product_day = "{{ data_interval_end.strftime('%Y-%m-%d') }}"
    sensor = PythonSensor(task_id="ready_products", python_callable=has_file,
                          op_kwargs={"source": "products", "day": product_day}, mode="reschedule",
                          poke_interval=60, timeout=7200)
    load = PythonOperator(task_id="ingest_products", python_callable=ingest,
                          op_kwargs={"source": "products", "day": product_day})
    sensor >> load >> trigger("data_ready", product_day)


def discover(day):
    """A late arrival or D-4 correction is picked up without a manual DAG trigger."""
    from commerce.ingestion import ingest_files
    from commerce.storage import committed
    landing, raw = store("landing"), store("raw")
    changed = False
    stop = pendulum.parse(day)
    for offset in range(8):
        source_day = stop.subtract(days=offset).to_date_string()
        for source in ("items", "customers", "products", "fx"):
            pending = [k for k in landing.list(f"{source}/date={source_day}/") if k.endswith("/_SUCCESS")
                       and not committed(raw, k.rsplit("/", 1)[0])]
            if pending:
                ingest_files(source_day, source)
                changed = True
    return changed


with DAG("commerce_late_files", start_date=START, schedule="*/15 * * * *", catchup=False,
         max_active_runs=1, default_args=DEFAULTS, tags=["commerce", "recovery"]) as late_dag:
    detect = ShortCircuitOperator(task_id="discover", python_callable=discover, op_kwargs={"day": "{{ ds }}"})
    detect >> trigger("data_ready")
    detect >> execute_job("refresh_vault_and_archive", "vault", ["vault", "--date", "{{ ds }}"])


with DAG("commerce_process", start_date=START, schedule=None, catchup=False,
         max_active_runs=1, default_args=DEFAULTS, tags=["commerce", "publication"]) as processing_dag:
    @task
    def prepare(**context):
        conf = context["dag_run"].conf
        date = conf.get("date", context["ds"])
        # One processing identity across Spark, BigQuery and status records.
        identity = digest(canonical([context["run_id"], conf]))[:24]
        Warehouse().record_run(identity, date, "PROCESSING")
        return {"run_id": identity, "date": date}

    prepared = prepare()
    processing_id = "{{ ti.xcom_pull(task_ids='prepare')['run_id'] }}"
    processing_day = "{{ ti.xcom_pull(task_ids='prepare')['date'] }}"
    spark = DataprocCreateBatchOperator(task_id="spark", project_id=PROJECT, region=REGION,
        batch_id="commerce-" + processing_id + "-{{ ti.try_number }}", deferrable=True,
        batch={
            "pyspark_batch": {"main_python_file_uri": f"gs://{ARTIFACT}/spark/job.py",
                "python_file_uris": [f"gs://{ARTIFACT}/platform.zip"],
                "archive_uris": [f"gs://{ARTIFACT}/contracts.zip#contracts"],
                "args": ["--run-id", processing_id, "--run-date", processing_day,
                    "--raw-bucket", f"{PROJECT}-commerce-raw", "--processed-bucket", f"{PROJECT}-commerce-processed",
                    "--quarantine-bucket", f"{PROJECT}-commerce-quarantine", "--token-key-secret", os.environ["TOKEN_KEY_SECRET"]]},
            "environment_config": {"execution_config": {"service_account": os.environ["SPARK_SERVICE_ACCOUNT"],
                                      "subnetwork_uri": os.environ["SUBNETWORK"]}},
            "runtime_config": {"version": "2.2", "container_image": os.environ["SPARK_IMAGE"],
                "properties": {"spark.executor.instances": "2",
                "spark.dataproc.driverEnv.PYSPARK_PYTHON": "/usr/local/bin/python3",
                "spark.executorEnv.PYSPARK_PYTHON": "/usr/local/bin/python3",
                "spark.dataproc.lineage.enabled": "true",
                "spark.driver.cores": "4", "spark.executor.cores": "4", "spark.sql.adaptive.skewJoin.enabled": "true"}},
            "labels": {"owner": "commerce-engineering", "run_id": processing_id},
        })
    publish = execute_job("publish", "publisher", ["publish", "--run-id", processing_id, "--date", processing_day])
    prepared >> spark >> publish


def emit_metrics():
    import time
    from google.cloud import monitoring_v3
    warehouse = Warehouse()
    rows = warehouse.execute(f"SELECT MAX(source_watermark) watermark FROM `{PROJECT}.ops.partition_status` WHERE dataset='operational_orders'")
    age = max(0, time.time() - rows[0].watermark.timestamp()) if rows and rows[0].watermark else 86400.0
    client = monitoring_v3.MetricServiceClient()
    series = monitoring_v3.TimeSeries()
    series.metric.type = "custom.googleapis.com/commerce/freshness_seconds"
    series.metric.labels["dataset"] = "operational_orders"
    series.resource.type = "global"
    series.resource.labels["project_id"] = PROJECT
    point = monitoring_v3.Point()
    point.interval.end_time.seconds = int(time.time())
    point.value.double_value = float(age)
    series.points = [point]
    counters = warehouse.execute(f"SELECT COUNT(*) pipeline_runs,COALESCE(SUM(rows_processed),0) rows_processed,COALESCE(SUM(quarantined_rows),0) quarantined_rows FROM `{PROJECT}.ops.runs` WHERE run_date=CURRENT_DATE()")
    all_series = [series]
    for name in ("pipeline_runs", "rows_processed", "quarantined_rows"):
        metric = monitoring_v3.TimeSeries()
        metric.metric.type = "custom.googleapis.com/commerce/" + name
        metric.resource.type = "global"
        metric.resource.labels["project_id"] = PROJECT
        reading = monitoring_v3.Point()
        reading.interval.end_time.seconds = int(time.time())
        reading.value.int64_value = int(counters[0][name])
        metric.points = [reading]
        all_series.append(metric)
    client.create_time_series(name=f"projects/{PROJECT}", time_series=all_series)


with DAG("commerce_observability", start_date=START, schedule="*/5 * * * *", catchup=False,
         max_active_runs=1, default_args=DEFAULTS) as monitor_dag:
    PythonOperator(task_id="freshness", python_callable=emit_metrics)
