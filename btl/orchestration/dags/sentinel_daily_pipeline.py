"""Apache Airflow DAG: sentinel_daily_pipeline
Canonical Production Big Data Orchestration DAG synchronized with scripts/run_e2e_pipeline.py:
  Stage 1: Source / Dataset / Crawler
  Stage 2: Kafka Producer -> Kafka -> RawConsumer
  Stage 3: MinIO Bronze Verification
  Stage 4: Spark Batch -> Silver / Quarantine / DQ
  Stage 5: Spark Gold Marts & Anomaly Events
  Stage 6: PostgreSQL Warehouse -> Dashboard Verification
"""
import sys
import time
import datetime
from pathlib import Path
from typing import Any, Dict

REPO_ROOT = Path(__file__).resolve().parent.parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from config.settings import settings
from storage.storage_manager import storage
from scripts.run_e2e_pipeline import (
    configure_pipeline_mode,
    stage_1_ingest_sources,
    stage_2_kafka_produce_and_consume,
    stage_3_verify_bronze,
    stage_4_spark_batch_silver_dq,
    stage_5_spark_gold_marts,
    stage_6_warehouse_and_dashboard,
)

# Simulation-friendly Airflow DAG definition
try:
    from airflow import DAG
    from airflow.operators.python import PythonOperator
    HAS_AIRFLOW = True
except ImportError:
    HAS_AIRFLOW = False

    class DAG:
        def __init__(self, dag_id: str, default_args: dict, schedule_interval: str, catchup: bool = False):
            self.dag_id = dag_id
            self.default_args = default_args
            self.schedule_interval = schedule_interval
            self.catchup = catchup
            self.tasks = []

    class PythonOperator:
        def __init__(self, task_id: str, python_callable: Any, dag: Any):
            self.task_id = task_id
            self.python_callable = python_callable
            self.dag = dag
            if dag:
                dag.tasks.append(self)

        def __rshift__(self, other):
            return other


def report_run_failure(context):
    from operations.status import OperationStatus
    from orchestration.run_manifest import load_manifest, manifest_path, save_manifest
    mode = context.get('params', {}).get('mode', settings.runtime_mode)
    run_id = str(context.get('run_id') or '')
    if run_id:
        try:
            settings.set_runtime_mode(mode)
            storage.set_mode(mode)
            m_path = manifest_path(run_id)
            if storage.object_exists(m_path):
                m = load_manifest(m_path)
                if m.status == 'running':
                    m.status = 'failed'
                    save_manifest(m)
        except Exception:
            pass
    with OperationStatus(mode=mode) as status:
        status.fail(run_id)


default_args = {
    'owner': 'sentinel_data_engineering',
    'depends_on_past': False,
    'start_date': datetime.datetime(2026, 9, 24),
    'email_on_failure': False,
    'on_failure_callback': report_run_failure,
    'retries': 2,
    'retry_delay': datetime.timedelta(minutes=5),
}

dag = DAG(
    'sentinel_daily_pipeline',
    default_args=default_args,
    schedule_interval=None,  # Managed live schedules live in sentinel_sources.
    catchup=False
)

from orchestration.run_manifest import (
    RunManifest,
    RunLease,
    checkpoint_stage,
    load_manifest,
    manifest_path,
    reference_canonical_output,
    reference_output,
    refresh_working_outputs,
    save_manifest,
)
import uuid


def _record_dag_stage(manifest: RunManifest, stage: str, payload: dict, extra_outputs: list | None = None) -> str:
    stage_file = manifest_path(manifest.run_id).rsplit("/", 1)[0] + "/stages/" + stage + ".json"
    if storage.object_exists(stage_file):
        if storage.read_json(stage_file) != payload:
            raise ValueError(f"Existing stage evidence differs for {stage}")
    else:
        storage.write_json(stage_file, payload)
    outputs = [reference_output(stage_file)] + list(extra_outputs or [])
    refresh_working_outputs(manifest, stage)
    return checkpoint_stage(manifest, stage, outputs=outputs)


def _manifest(context):
    path = context.get("manifest_path")
    ti = context.get("ti") or context.get("task_instance")
    if path is None and ti is not None:
        path = ti.xcom_pull(task_ids="start", key="return_value")["manifest_path"]
    if not path:
        raise ValueError("Task requires a run manifest")
    mode = context.get("params", {}).get("mode", settings.runtime_mode)
    settings.set_runtime_mode(mode)
    storage.set_mode(mode)
    m = load_manifest(path)
    if m.mode != mode:
        raise ValueError("Manifest mode differs from worker mode")
    lease = RunLease(m.mode)
    try:
        lease.assert_owner(m.run_id)
    finally:
        lease.close()
    return m


def _task_start(**context):
    mode = context.get("params", {}).get("mode", settings.runtime_mode)
    mode = configure_pipeline_mode(mode)
    run_id = str(context.get("run_id") or uuid.uuid4())
    from orchestration.run_manifest import manifest_path,heartbeat,local_owner
    existing_path=manifest_path(run_id)
    if storage.object_exists(existing_path) and load_manifest(existing_path).status!='running':
        raise ValueError('Existing run requires explicit recovery; lease is unchanged')
    lease = RunLease(mode)
    acquired=False
    try:
        lease.acquire(run_id)
        acquired=True
        import hashlib
        path = f"runs/{hashlib.sha256(run_id.encode()).hexdigest()}/manifest.json"
        if storage.object_exists(path):
            manifest = load_manifest(path)
            if manifest.run_id != run_id or manifest.mode != mode or manifest.status != "running":
                raise ValueError("Existing manifest cannot resume this run")
        else:
            manifest = RunManifest(run_id=run_id, mode=mode)
            path = save_manifest(manifest)
        owner=({'kind':'airflow','dag_id':context['ti'].dag_id,'dag_run_id':run_id} if context.get('ti') else local_owner())
        heartbeat(manifest,owner=owner)
        path = _record_dag_stage(manifest, "start", {"run_id": run_id, "mode": mode})
    except Exception:
        if acquired:lease.release(run_id)
        raise
    finally:
        lease.close()
    from operations.status import OperationStatus
    with OperationStatus(mode=mode) as status:
        status.start(run_id,'commerce','unverified')
    return {"manifest_path": path, "run_id": run_id}


def task_start(**context):
    from operations.backup import writer_admission
    mode=context.get('params',{}).get('mode',settings.runtime_mode)
    with writer_admission(mode):
        return _task_start(**context)


def task_collect_and_publish(**context):
    m = _manifest(context)
    s1 = stage_1_ingest_sources(source_type=m.source_type)
    s2 = stage_2_kafka_produce_and_consume(
        products_raw=s1["products_raw"], reviews_raw=s1["reviews_raw"],
        prices_raw=s1["prices_raw"], effective_mode=m.mode,
    )
    s3 = stage_3_verify_bronze(consume_result=s2, effective_mode=m.mode)
    m.batches_by_topic = s3["batches_by_topic"]
    m.required_datasets = ["products", "reviews"] + (["prices"] if s1["prices_raw"] else [])
    extra = [reference_canonical_output(item) for paths in m.batches_by_topic.values() for item in paths]
    saved = _record_dag_stage(
        m,
        "collect_and_publish",
        {"batches_by_topic": m.batches_by_topic, "required_datasets": m.required_datasets},
        extra_outputs=extra,
    )
    return {"manifest_path": saved}


def task_spark_batch(**context):
    m = _manifest(context)
    if not m.batches_by_topic:
        raise ValueError("Run manifest contains no Bronze batches")
    s4 = stage_4_spark_batch_silver_dq(
        batches_by_topic=m.batches_by_topic, include_prices="prices" in m.required_datasets,
        run_id=m.run_id,
    )
    etl = s4["etl_res"]
    m.dq_metrics = [etl[k] for k in ("products_dq", "reviews_dq", "prices_dq") if etl.get(k)]
    m.dq_report_ids = [f"dq:{m.run_id}:{d}" for d in m.required_datasets]
    from spark.spark_session import SparkSessionFactory
    m.silver_paths = {d: SparkSessionFactory.resolve_storage_path(d, layer="silver") for d in m.required_datasets}
    saved = _record_dag_stage(
        m,
        "spark_batch",
        {"dq_report_ids": m.dq_report_ids, "silver_paths": m.silver_paths},
    )
    return {"manifest_path": saved, "dq_metrics": m.dq_metrics}


def task_data_quality(**context):
    m = _manifest(context)
    from spark.quality.spark_dq import SparkDataQualityEvaluator
    gate = SparkDataQualityEvaluator.check_dq_gate(
        m.dq_metrics, run_id=m.run_id, required_datasets=m.required_datasets,
    )
    _record_dag_stage(m, "data_quality", {"gate_passed": True, "run_id": m.run_id})
    return gate


def task_gold_analytics(**context):
    import pandas as pd
    m = _manifest(context)
    s5 = stage_5_spark_gold_marts(dq_metrics=m.dq_metrics, run_id=m.run_id,
                                 required_datasets=m.required_datasets, source_run_id=m.run_id,
                                 df_prices=None if 'prices' in m.required_datasets else pd.DataFrame())
    payload = {"marts": list(s5["marts"]), "anomalies_count": s5["anomalies_count"]}
    _record_dag_stage(m, "gold_analytics", payload)
    return payload


def task_warehouse_upsert(**context):
    m = _manifest(context)
    res = stage_6_warehouse_and_dashboard(effective_mode=m.mode)
    _record_dag_stage(m, "warehouse_upsert", {"synced": sorted(list((res or {}).get("synced_tables", {})))})
    return res


def task_finish(**context):
    m = _manifest(context)
    import pandas as pd
    from database.warehouse import WarehouseManager
    wh = WarehouseManager(mode=m.mode)
    try:
        wh.upsert_dataframe("pipeline_metrics", pd.DataFrame([{
            "metric_id": f"dag:{m.run_id}", "stage": "dag_sentinel_daily",
            "metric_name": "execution_success", "metric_value": 1.0, "unit": "status",
            "timestamp": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        }]), conflict_keys=["metric_id"])
    finally:
        wh.close()
    from operations.status import OperationStatus
    with OperationStatus(mode=m.mode) as status:
        received=sum(int(row.get('records_received',0)) for row in m.dq_metrics)
        valid=sum(int(row.get('records_valid',0)) for row in m.dq_metrics)
        quarantined=sum(int(row.get('records_quarantined',0)) for row in m.dq_metrics)
        status.finish(m.run_id,received,valid,quarantined)
    m.status = "completed"
    _record_dag_stage(m, "finish", {"run_id": m.run_id, "status": "completed"})
    lease = RunLease(m.mode)
    try:
        lease.release(m.run_id)
    finally:
        lease.close()
    return {"run_id": m.run_id, "status": "SUCCESS"}


# Define Tasks
start = PythonOperator(task_id='start', python_callable=task_start, dag=dag)
collect = PythonOperator(task_id='collect_and_publish', python_callable=task_collect_and_publish, dag=dag)
spark_batch = PythonOperator(task_id='spark_batch', python_callable=task_spark_batch, dag=dag)
data_quality = PythonOperator(task_id='data_quality', python_callable=task_data_quality, dag=dag)
gold_analytics = PythonOperator(task_id='gold_analytics', python_callable=task_gold_analytics, dag=dag)
warehouse_upsert = PythonOperator(task_id='warehouse_upsert', python_callable=task_warehouse_upsert, dag=dag)
finish = PythonOperator(task_id='finish', python_callable=task_finish, dag=dag)

# Pipeline Dependencies
start >> collect >> spark_batch >> data_quality >> gold_analytics >> warehouse_upsert >> finish


def run_dag_standalone(mode: str = None):
    """Executes the complete canonical DAG sequentially in standalone CLI mode."""
    if mode is not None:
        settings.set_runtime_mode(mode)
        storage.set_mode(mode)
    print(f"Executing Airflow DAG: {dag.dag_id} (Standalone Runner, mode={settings.runtime_mode})")
    start_result = task_start()
    context = {"manifest_path": start_result["manifest_path"]}
    task_collect_and_publish(**context)
    task_spark_batch(**context)
    task_data_quality(**context)
    task_gold_analytics(**context)
    task_warehouse_upsert(**context)
    task_finish(**context)
    print(f"Airflow DAG '{dag.dag_id}' finished with status: SUCCESS")


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description="SentinelAI Standalone DAG Runner")
    parser.add_argument("--mode", choices=["integration", "local", "test"], default=None)
    args = parser.parse_args()
    try:
        run_dag_standalone(mode=args.mode)
    except Exception as exc:
        print(f"\n[DAG FAILED] {exc}", file=sys.stderr)
        sys.exit(1)


def recovery_stage_executor(manifest, next_stage, operation_id):
    """Resume a verified canonical stage; collection uses pinned captured rows."""
    from orchestration.run_manifest import manifest_path,reference_output,save_manifest
    path=manifest_path(manifest.run_id)
    context={'manifest_path':path,'params':{'mode':manifest.mode},'run_id':manifest.run_id}
    if next_stage=='start':
        raise ValueError('No verified source capture exists; abort and create a new captured run')
    if next_stage=='collect_and_publish':
        previous=manifest.checkpoints['start']['outputs']
        if len(previous)!=1:raise ValueError('Pinned source capture receipt required')
        captured=storage.read_json(previous[0]['path'])
        result=stage_2_kafka_produce_and_consume(products_raw=captured['products_raw'],
            reviews_raw=captured['reviews_raw'],prices_raw=captured['prices_raw'],effective_mode=manifest.mode)
        bronze=stage_3_verify_bronze(result,effective_mode=manifest.mode)
        manifest.batches_by_topic=bronze['batches_by_topic']
        save_manifest(manifest)
        payload={'transport':result,'bronze':bronze}
    elif next_stage=='finish':
        # Preserve the failed original operational run; recovery has its own
        # durable success identity and does not falsify the earlier failure.
        from operations.status import OperationStatus
        recovery_id='recovered:'+manifest.run_id
        with OperationStatus(mode=manifest.mode) as status:
            row=status._execute('SELECT state FROM operations_runs WHERE run_id=?',(recovery_id,)).fetchone()
            if row is None:
                group=next((row.get('source_group') for row in manifest.dq_metrics if row.get('source_group')),'unverified')
                status.start(recovery_id,'commerce',group)
                status.finish(recovery_id,sum(int(row.get('records_received',0)) for row in manifest.dq_metrics),
                    sum(int(row.get('records_valid',0)) for row in manifest.dq_metrics),
                    sum(int(row.get('records_quarantined',0)) for row in manifest.dq_metrics))
            elif row[0]!='success':raise ValueError('Recovery telemetry is not committed; inspect before retry')
        manifest.result=True
        payload={'completed':True,'recovered_run_id':manifest.run_id}
    else:
        functions={'spark_batch':task_spark_batch,'data_quality':task_data_quality,
            'gold_analytics':task_gold_analytics,'warehouse_upsert':task_warehouse_upsert}
        if next_stage not in functions:raise ValueError('Unknown canonical stage')
        payload=functions[next_stage](**context)
        latest=load_manifest(path)
        manifest.__dict__.update(latest.__dict__)
    evidence=path.rsplit('/',1)[0]+'/recovery/'+operation_id+'.json'
    if storage.object_exists(evidence):
        if storage.read_json(evidence)!=payload:raise ValueError('Recovery operation evidence changed')
    else:storage.write_json(evidence,payload)
    from orchestration.run_manifest import refresh_working_outputs
    refresh_working_outputs(manifest,next_stage)
    outputs=[reference_output(evidence)]
    if next_stage=='collect_and_publish':
        from orchestration.run_manifest import reference_canonical_output
        outputs += [reference_canonical_output(item) for paths in manifest.batches_by_topic.values() for item in paths]
    return outputs
