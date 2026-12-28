"""Recovery must never mistake a quiet heartbeat for stopped writer evidence."""

import hashlib
import json
import os
from pathlib import Path
import socket
import subprocess
import sys

import pytest

pytestmark = pytest.mark.unit


def stopped_owner():
    process = subprocess.Popen([sys.executable, "-c", "pass"])
    process.wait(timeout=10)
    return {"kind": "local", "hostname": socket.gethostname(), "pids": [process.pid]}


def prepared_run():
    from orchestration.run_manifest import RunManifest, RunLease, checkpoint_stage, reference_output, save_manifest
    from storage.storage_manager import storage

    storage.write_json("bronze/recovery/input.json", {"rows": 2})
    manifest = RunManifest("recover-me", "test", owner=stopped_owner(), stage_order=["bronze", "silver"])
    checkpoint_stage(manifest, "bronze", outputs=[reference_output("bronze/recovery/input.json")])
    path = save_manifest(manifest)
    lease = RunLease("test")
    lease.acquire(manifest.run_id)
    lease.close()
    return path, manifest


def test_checkpoint_preserves_old_fields_and_records_verified_output():
    from orchestration.run_manifest import RunManifest, checkpoint_stage, load_manifest, reference_output
    from storage.storage_manager import storage

    storage.write_json("bronze/input.json", {"rows": 2})
    manifest = RunManifest("checkpoint", "test", stage_order=["bronze", "silver"])
    path = checkpoint_stage(manifest, "bronze", outputs=[reference_output("bronze/input.json")])
    loaded = load_manifest(path)
    assert loaded.checkpoints["bronze"]["state"] == "completed"
    assert (
        loaded.checkpoints["bronze"]["outputs"][0]["sha256"]
        == hashlib.sha256((storage.base_dir / "bronze/input.json").read_bytes()).hexdigest()
    )
    assert loaded.heartbeat_at
    assert loaded.required_datasets == ["products", "reviews"]


def test_plan_is_exclusive_and_pins_outputs(tmp_path):
    from operations.recovery import plan_recovery

    path, _ = prepared_run()
    target = tmp_path / "plan.json"
    plan = plan_recovery(path, target)
    assert plan["next_stage"] == "silver"
    assert plan["operation_id"]
    assert len(plan["plan_hash"]) == 64
    with pytest.raises(FileExistsError):
        plan_recovery(path, target)


def test_live_pid_cannot_be_recovered_even_with_old_heartbeat(tmp_path):
    from operations.recovery import plan_recovery
    from orchestration.run_manifest import save_manifest

    path, manifest = prepared_run()
    manifest.owner["pids"] = [os.getpid()]
    manifest.heartbeat_at = "2000-01-01T00:00:00+00:00"
    save_manifest(manifest)
    with pytest.raises(RuntimeError, match="live|running"):
        plan_recovery(path, tmp_path / "plan.json", action="abort")


def test_legacy_missing_owner_cannot_self_attest_stopped(tmp_path):
    from operations.recovery import plan_recovery
    from orchestration.run_manifest import save_manifest

    path, manifest = prepared_run()
    manifest.owner = {"writers_stopped": True}
    save_manifest(manifest)
    with pytest.raises(ValueError, match="owner|evidence"):
        plan_recovery(path, tmp_path / "plan.json")


def test_modified_output_blocks_plan(tmp_path):
    from operations.recovery import plan_recovery
    from storage.storage_manager import storage

    path, _ = prepared_run()
    storage.write_json("bronze/recovery/input.json", {"rows": 3})
    with pytest.raises(ValueError, match="output|Output"):
        plan_recovery(path, tmp_path / "plan.json")


def test_abort_releases_only_verified_owner_and_is_idempotent(tmp_path):
    from operations.recovery import plan_recovery, apply_recovery
    from orchestration.run_manifest import load_manifest, RunLease

    path, manifest = prepared_run()
    plan_path = tmp_path / "abort.json"
    plan = plan_recovery(path, plan_path, action="abort")
    result = apply_recovery(plan_path, plan["plan_hash"])
    assert result["status"] == "aborted"
    assert load_manifest(path).status == "aborted"
    assert apply_recovery(plan_path, plan["plan_hash"]) == result
    lease = RunLease("test")
    lease.acquire("new-run")
    lease.release("new-run")
    lease.close()


def test_resume_uses_stable_operation_id_and_skips_verified_stage(tmp_path):
    from operations.recovery import plan_recovery, apply_recovery
    from orchestration.run_manifest import load_manifest, reference_output
    from storage.storage_manager import storage

    path, _ = prepared_run()
    plan_path = tmp_path / "resume.json"
    plan = plan_recovery(path, plan_path)

    def executor(manifest, stage, operation_id):
        assert stage == "silver"
        assert operation_id == plan["operation_id"]
        assert manifest.checkpoints["bronze"]["state"] == "completed"
        storage.write_json("silver/recovered.json", {"operation_id": operation_id})
        return [reference_output("silver/recovered.json")]

    result = apply_recovery(plan_path, plan["plan_hash"], executor=executor)
    assert result["status"] == "completed"
    assert load_manifest(path).checkpoints["silver"]["operation_id"] == plan["operation_id"]
    assert apply_recovery(plan_path, plan["plan_hash"], executor=lambda *args: pytest.fail("replayed")) == result


def test_changed_manifest_or_plan_is_refused(tmp_path):
    from operations.recovery import plan_recovery, apply_recovery
    from orchestration.run_manifest import load_manifest, save_manifest

    path, _ = prepared_run()
    plan_path = tmp_path / "plan.json"
    plan = plan_recovery(path, plan_path, action="abort")
    manifest = load_manifest(path)
    manifest.source_type = "crawler"
    save_manifest(manifest)
    with pytest.raises(ValueError, match="manifest"):
        apply_recovery(plan_path, plan["plan_hash"])
    data = json.loads(plan_path.read_text())
    data["action"] = "resume"
    plan_path.write_text(json.dumps(data))
    with pytest.raises(ValueError, match="hash"):
        apply_recovery(plan_path, plan["plan_hash"])


def test_abort_refuses_writer_admission_even_when_owner_stopped(tmp_path):
    from operations.recovery import plan_recovery, apply_recovery
    from operations.backup import writer_admission

    path, _ = prepared_run()
    plan_path = tmp_path / "plan.json"
    plan = plan_recovery(path, plan_path, action="abort")
    with writer_admission("test"):
        with pytest.raises(RuntimeError, match="busy"):
            apply_recovery(plan_path, plan["plan_hash"])


def test_airflow_requires_actual_terminal_backend_adapter(tmp_path):
    from operations.recovery import plan_recovery
    from orchestration.run_manifest import save_manifest

    path, manifest = prepared_run()
    manifest.owner = {"kind": "airflow", "dag_id": "commerce", "dag_run_id": "daily"}
    save_manifest(manifest)
    with pytest.raises(ValueError, match="Airflow|adapter"):
        plan_recovery(path, tmp_path / "no-adapter.json")


def test_canonical_writer_failure_retains_lease_and_manifest():
    from orchestration.run_manifest import canonical_writer, RunLease, load_manifest, manifest_path

    @canonical_writer
    def failing(mode=None, run_id=None):
        raise RuntimeError("interrupted")

    with pytest.raises(RuntimeError, match="interrupted"):
        failing(mode="test", run_id="failed-cli")
    manifest = load_manifest(manifest_path("failed-cli"))
    assert manifest.status == "failed"
    assert manifest.owner["pids"] == [os.getpid()]
    lease = RunLease("test")
    lease.assert_owner("failed-cli")
    lease.release("failed-cli")
    lease.close()


def test_completed_stage_without_output_evidence_refuses_resume(tmp_path):
    from operations.recovery import plan_recovery
    from orchestration.run_manifest import save_manifest

    path, manifest = prepared_run()
    manifest.checkpoints["bronze"]["outputs"] = []
    save_manifest(manifest)
    with pytest.raises(ValueError, match="output manifest"):
        plan_recovery(path, tmp_path / "missing-output.json")


def test_interrupted_resume_reuses_operation_id_after_actual_process_exit(tmp_path):
    from config.settings import settings
    from operations.recovery import plan_recovery, apply_recovery
    from orchestration.run_manifest import reference_output
    from storage.storage_manager import storage

    path, _ = prepared_run()
    plan_path = tmp_path / "retry.json"
    plan = plan_recovery(path, plan_path)
    script = """
import os, sys
from pathlib import Path
from config.settings import settings
settings.set_runtime_mode('test')
settings.database.sqlite_path = Path(sys.argv[1])
from storage.storage_manager import storage
storage.set_mode('test', base_dir=Path(sys.argv[2]))
from operations.recovery import apply_recovery
def interrupted(manifest, stage, operation_id):
    storage.write_json('silver/retry.json', {'operation_id': operation_id})
    os._exit(23)
apply_recovery(sys.argv[3], sys.argv[4], executor=interrupted)
"""
    child = subprocess.run(
        [
            sys.executable,
            "-c",
            script,
            str(settings.database.sqlite_path),
            str(storage.base_dir),
            str(plan_path),
            plan["plan_hash"],
        ],
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert child.returncode == 23, child.stderr

    def retry(manifest, stage, operation_id):
        # An idempotent sink can recognize the interrupted operation's output.
        assert storage.read_json("silver/retry.json") == {"operation_id": operation_id}
        return [reference_output("silver/retry.json")]

    assert apply_recovery(plan_path, plan["plan_hash"], executor=retry)["status"] == "completed"


def test_cli_inspect_and_abort_are_explicit_and_do_not_import_executor(tmp_path, capsys):
    from scripts.recover_pipeline import main
    from operations.recovery import plan_recovery
    from orchestration.run_manifest import load_manifest

    path, _ = prepared_run()
    assert main(["inspect", "--mode", "test", "--manifest", path]) == 0
    assert json.loads(capsys.readouterr().out)["manifest"]["run_id"] == "recover-me"
    plan_path = tmp_path / "cli-abort.json"
    plan = plan_recovery(path, plan_path, action="abort")
    assert main(["abort", "--mode", "test", "--plan", str(plan_path), "--plan-hash", plan["plan_hash"]]) == 0
    assert load_manifest(path).status == "aborted"


def test_completed_cli_retry_verifies_outputs_before_reusing_result():
    from orchestration.run_manifest import canonical_writer, checkpoint_stage, current_manifest, reference_output
    from storage.storage_manager import storage

    @canonical_writer
    def publish(mode=None, run_id=None):
        manifest = current_manifest()
        manifest.stage_order = ["publish"]
        storage.write_json("gold/receipt.json", {"rows": 2})
        checkpoint_stage(manifest, "publish", outputs=[reference_output("gold/receipt.json")])
        return {"published": 2}

    assert publish(mode="test", run_id="committed") == {"published": 2}
    assert publish(mode="test", run_id="committed") == {"published": 2}
    storage.write_json("gold/receipt.json", {"rows": 3})
    with pytest.raises(ValueError, match="output"):
        publish(mode="test", run_id="committed")


def test_opaque_completed_cli_has_no_verified_replay_receipt():
    from orchestration.run_manifest import canonical_writer, completed_result

    @canonical_writer
    def opaque(mode=None, run_id=None):
        return True

    assert opaque(mode="test", run_id="opaque") is True
    with pytest.raises(ValueError, match="checkpoint|resumable"):
        completed_result("opaque", "test")


def test_retry_after_durable_stage_checkpoint_does_not_execute_stage_twice(tmp_path):
    from config.settings import settings
    from operations.recovery import plan_recovery, apply_recovery
    from storage.storage_manager import storage

    path, _ = prepared_run()
    plan_path = tmp_path / "checkpointed-retry.json"
    plan = plan_recovery(path, plan_path)
    script = """
import os, sys
from pathlib import Path
from config.settings import settings
settings.set_runtime_mode('test')
settings.database.sqlite_path = Path(sys.argv[1])
from storage.storage_manager import storage
storage.set_mode('test', base_dir=Path(sys.argv[2]))
from operations.recovery import apply_recovery
from orchestration.run_manifest import checkpoint_stage, reference_output
def interrupted(manifest, stage, operation_id):
    storage.write_json('silver/checkpointed.json', {'operation_id': operation_id})
    checkpoint_stage(manifest, stage, outputs=[reference_output('silver/checkpointed.json')], operation_id=operation_id)
    os._exit(23)
apply_recovery(sys.argv[3], sys.argv[4], executor=interrupted)
"""
    child = subprocess.run(
        [
            sys.executable,
            "-c",
            script,
            str(settings.database.sqlite_path),
            str(storage.base_dir),
            str(plan_path),
            plan["plan_hash"],
        ],
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert child.returncode == 23, child.stderr
    result = apply_recovery(
        plan_path, plan["plan_hash"], executor=lambda *args: pytest.fail("completed stage replayed")
    )
    assert result["status"] == "completed"


def test_retry_finishes_abort_lease_release_after_manifest_commit(tmp_path, monkeypatch):
    import operations.recovery as recovery
    from orchestration.run_manifest import RunLease

    path, _ = prepared_run()
    plan_path = tmp_path / "abort-retry.json"
    plan = recovery.plan_recovery(path, plan_path, action="abort")
    original = recovery._release

    def interrupted(*args):
        raise RuntimeError("lease release interrupted")

    monkeypatch.setattr(recovery, "_release", interrupted)
    with pytest.raises(RuntimeError, match="interrupted"):
        recovery.apply_recovery(plan_path, plan["plan_hash"])
    monkeypatch.setattr(recovery, "_release", original)
    assert recovery.apply_recovery(plan_path, plan["plan_hash"])["status"] == "aborted"
    lease = RunLease("test")
    lease.acquire("after-abort")
    lease.release("after-abort")
    lease.close()


def test_airflow_metadata_backend_identity_cannot_change_between_plan_and_apply(tmp_path):
    from operations.recovery import plan_recovery, apply_recovery
    from orchestration.run_manifest import save_manifest

    path, manifest = prepared_run()
    manifest.owner = {"kind": "airflow", "dag_id": "commerce", "dag_run_id": "daily"}
    save_manifest(manifest)

    class MetadataAdapter:
        # Boundary stand-in for a remote metadata connection; recovery and lease
        # persistence remain real and must reject changing this connection.
        database = "scheduler-a"

        def verify_stopped(self, owner):
            return {
                "kind": "airflow",
                "metadata_backend": {"database": self.database},
                "dag_state": "failed",
                "task_states": ["failed"],
            }

    adapter = MetadataAdapter()
    plan_path = tmp_path / "airflow.json"
    plan = plan_recovery(path, plan_path, action="abort", airflow_adapter=adapter)
    adapter.database = "scheduler-b"
    with pytest.raises(ValueError, match="Airflow.*backend|metadata.*backend"):
        apply_recovery(plan_path, plan["plan_hash"], airflow_adapter=adapter)


def test_recovery_rejects_changed_working_data_even_when_receipt_is_intact(tmp_path):
    from operations.recovery import plan_recovery
    from orchestration.run_manifest import save_manifest, reference_output
    from storage.storage_manager import storage

    path, manifest = prepared_run()
    storage.write_json("silver/working.json", {"rows": [1, 2]})
    manifest.working_outputs = [reference_output("silver/working.json")]
    save_manifest(manifest)
    storage.write_json("silver/working.json", {"rows": [99]})
    with pytest.raises(ValueError, match="Working output"):
        plan_recovery(path, tmp_path / "changed-working.json")


def test_managed_airflow_worker_records_child_pid_and_requires_it_to_stop(tmp_path, monkeypatch):
    from orchestration.run_manifest import worker_owner, save_manifest
    from operations.recovery import plan_recovery

    monkeypatch.setenv(
        "SENTINEL_AIRFLOW_OWNER", json.dumps({"dag_id": "sentinel_source_tiki", "dag_run_id": "scheduled__one"})
    )
    owner = worker_owner()
    assert owner["kind"] == "airflow" and owner["pids"] == [os.getpid()]
    path, manifest = prepared_run()
    manifest.owner = owner
    save_manifest(manifest)

    class TerminalMetadata:
        def verify_stopped(self, owner):
            return {
                "kind": "airflow",
                "metadata_backend": {"database": "scheduler"},
                "dag_state": "failed",
                "task_states": ["failed"],
            }

    with pytest.raises(RuntimeError, match="live"):
        plan_recovery(path, tmp_path / "still-live.json", airflow_adapter=TerminalMetadata())


def test_invalid_worker_owner_cannot_leave_a_lease_without_a_manifest(monkeypatch):
    from orchestration.run_manifest import canonical_writer, RunLease

    monkeypatch.setenv("SENTINEL_AIRFLOW_OWNER", "{}")

    @canonical_writer
    def publish(mode=None, run_id=None):
        return True

    with pytest.raises(ValueError, match="DagRun"):
        publish(mode="test", run_id="invalid-owner")
    lease = RunLease("test")
    try:
        lease.acquire("next-run")
        lease.release("next-run")
    finally:
        lease.close()


def test_explicit_bronze_batches_never_fall_back_to_a_different_runtime_topic(monkeypatch):
    from scripts.run_e2e_pipeline import stage_4_spark_batch_silver_dq
    monkeypatch.setattr('scripts.run_e2e_pipeline.SparkBatchETLJob',lambda:pytest.fail('Unpinned input reached the Spark engine'))
    with pytest.raises(ValueError,match='Pinned Bronze'):
        stage_4_spark_batch_silver_dq(batches_by_topic={'previous.products':['bronze/old.json']},include_prices=False)


def test_airflow_metadata_child_does_not_inherit_source_schema_options(tmp_path, monkeypatch):
    from operations.airflow_metadata import PREFIX, verify_terminal_run

    owner = {"dag_id": "sentinel_source_simulation", "dag_run_id": "scheduled__2026-11-28T04:00:00+00:00"}
    evidence = json.dumps({**owner, "metadata_backend": {"database": "airflow"}})
    fake = tmp_path / "airflow-python"
    # A source job's search_path hides Airflow's own tables (dag_run) from the scheduler DB.
    fake.write_text(f"#!/bin/sh\n[ -z \"$PGOPTIONS\" ] || exit 1\necho '{PREFIX}{evidence}'\n")
    fake.chmod(0o755)
    monkeypatch.setenv("AIRFLOW_METADATA_PYTHON", str(fake))
    monkeypatch.setenv("PGOPTIONS", "-c search_path=source_simulation")

    assert verify_terminal_run(owner)["dag_run_id"] == owner["dag_run_id"]
    assert os.environ["PGOPTIONS"] == "-c search_path=source_simulation"


def test_airflow_dag_tasks_record_stage_checkpoints_and_support_mid_dag_resume(tmp_path, monkeypatch):
    from types import SimpleNamespace
    import orchestration.dags.sentinel_daily_pipeline as dag_mod
    from operations.recovery import plan_recovery, apply_recovery
    from orchestration.run_manifest import load_manifest, save_manifest
    from storage.storage_manager import storage

    # Mock stage 1..6 to execute lightweight deterministic writes without spinning up Spark JVM
    monkeypatch.setattr(
        dag_mod,
        "stage_1_ingest_sources",
        lambda source_type="dataset": {
            "products_raw": [{"product_id": "p1"}],
            "reviews_raw": [{"review_id": "r1"}],
            "prices_raw": [],
        },
    )

    def fake_stage_2(products_raw, reviews_raw, prices_raw, effective_mode):
        storage.write_json("bronze/raw.products/b1.json", products_raw)
        storage.write_json("bronze/raw.reviews/b1.json", reviews_raw)
        return {"batches_by_topic": {"raw.products": ["bronze/raw.products/b1.json"], "raw.reviews": ["bronze/raw.reviews/b1.json"]}}

    monkeypatch.setattr(dag_mod, "stage_2_kafka_produce_and_consume", fake_stage_2)
    monkeypatch.setattr(dag_mod, "stage_3_verify_bronze", lambda consume_result, effective_mode: consume_result)
    monkeypatch.setattr(
        dag_mod,
        "stage_4_spark_batch_silver_dq",
        lambda **kwargs: {
            "etl_res": {
                "products_dq": {
                    "dataset_name": "products",
                    "run_id": kwargs["run_id"],
                    "records_received": 1,
                    "records_valid": 1,
                    "records_invalid": 0,
                    "records_quarantined": 0,
                    "records_duplicate": 0,
                    "records_missing": 0,
                    "dq_score": 100.0,
                    "source_group": "simulation",
                },
                "reviews_dq": {
                    "dataset_name": "reviews",
                    "run_id": kwargs["run_id"],
                    "records_received": 1,
                    "records_valid": 1,
                    "records_invalid": 0,
                    "records_quarantined": 0,
                    "records_duplicate": 0,
                    "records_missing": 0,
                    "dq_score": 100.0,
                    "source_group": "simulation",
                },
            }
        },
    )
    monkeypatch.setattr(
        "spark.quality.spark_dq.SparkDataQualityEvaluator.check_dq_gate",
        staticmethod(lambda metrics, run_id=None, required_datasets=None: {"passed": True, "run_id": run_id}),
    )
    monkeypatch.setattr(
        dag_mod,
        "stage_5_spark_gold_marts",
        lambda **kwargs: {"marts": {"product_daily_stats": 1}, "anomalies_count": 0},
    )
    monkeypatch.setattr(dag_mod, "stage_6_warehouse_and_dashboard", lambda effective_mode: {"synced_tables": {"products": 1}})

    ti = SimpleNamespace(dag_id="sentinel_daily_pipeline", xcom_pull=lambda **kw: None)
    start_res = dag_mod.task_start(run_id="airflow-mid-crash", params={"mode": "test"}, ti=ti)
    ctx = {"manifest_path": start_res["manifest_path"], "run_id": "airflow-mid-crash", "params": {"mode": "test"}, "ti": ti}
    dag_mod.task_collect_and_publish(**ctx)
    dag_mod.task_spark_batch(**ctx)
    dag_mod.task_data_quality(**ctx)
    # Simulate Airflow task failure at gold_analytics!
    dag_mod.report_run_failure(ctx)

    m = load_manifest(start_res["manifest_path"])
    assert m.status == "failed"
    assert list(m.checkpoints) == ["start", "collect_and_publish", "spark_batch", "data_quality"]

    # Mark owner as terminal in mock Airflow adapter and plan resume recovery
    class StoppedAirflowAdapter:
        def verify_stopped(self, owner):
            return {"dag_id": owner["dag_id"], "dag_run_id": owner["dag_run_id"], "metadata_backend": {"db": "airflow"}}

    # Clear live PID from owner to simulate dead Airflow task worker process
    m.owner.pop("pids", None)
    save_manifest(m)

    adapter = StoppedAirflowAdapter()
    plan_file = tmp_path / "resume_gold.json"
    plan = plan_recovery(start_res["manifest_path"], plan_file, action="resume", airflow_adapter=adapter)
    assert plan["next_stage"] == "gold_analytics"
    res1 = apply_recovery(plan_file, plan["plan_hash"], executor=dag_mod.recovery_stage_executor, airflow_adapter=adapter)
    assert res1["completed_stage"] == "gold_analytics"
    assert res1["status"] == "running"

    # Continue through warehouse_upsert and finish -> terminal status MUST be 'completed'
    for idx, expected_stage in enumerate(("warehouse_upsert", "finish")):
        m2 = load_manifest(start_res["manifest_path"])
        m2.owner = stopped_owner()
        save_manifest(m2)
        pf = tmp_path / f"resume_{idx}.json"
        p = plan_recovery(start_res["manifest_path"], pf, action="resume")
        assert p["next_stage"] == expected_stage
        out = apply_recovery(pf, p["plan_hash"], executor=dag_mod.recovery_stage_executor)
    assert out["status"] == "completed"
    assert load_manifest(start_res["manifest_path"]).status == "completed"


def test_airflow_owner_with_retired_container_host_recovers_only_when_explicitly_declared(tmp_path, monkeypatch):
    import socket
    from operations.recovery import AirflowMetadataAdapter, apply_recovery, plan_recovery
    from orchestration.run_manifest import RunLease, load_manifest, save_manifest
    from scripts.recover_pipeline import main

    # 1. Local owner on another host MUST ALWAYS refuse even if retired_hosts is supplied.
    local_path, local_manifest = prepared_run()
    local_manifest.owner = {"kind": "local", "hostname": "retired-local-box", "pids": [4242]}
    save_manifest(local_manifest)
    with pytest.raises(ValueError, match="same-host"):
        plan_recovery(local_path, tmp_path / "local-refused.json", action="abort", retired_hosts={"retired-local-box"})
    lease = RunLease("test")
    lease.release(local_manifest.run_id)
    lease.close()

    # 2. Airflow owner with recorded PIDs on a replaced container host refuses by default,
    # refuses if current hostname is passed as retired, and succeeds only when both
    # Airflow metadata DB proves terminal state AND the retired container hostname is declared.
    path, manifest = prepared_run()
    manifest.owner = {
        "kind": "airflow",
        "dag_id": "sentinel_source_tiki",
        "dag_run_id": "scheduled__2026-12-08T09:00:00+00:00",
        "hostname": "retired-airflow-container-1a2b3c",
        "pids": [4242],
    }
    save_manifest(manifest)

    monkeypatch.setattr(
        AirflowMetadataAdapter,
        "verify_stopped",
        lambda self, owner: {
            "kind": "airflow",
            "dag_id": owner["dag_id"],
            "dag_run_id": owner["dag_run_id"],
            "dag_state": "failed",
            "task_states": {"collect": "failed"},
            "metadata_backend": {"database": "airflow_meta"},
        },
    )

    with pytest.raises(ValueError, match="same-host"):
        plan_recovery(path, tmp_path / "default-refused.json", action="abort", airflow_adapter=AirflowMetadataAdapter())

    with pytest.raises(ValueError, match="Current host|current host"):
        plan_recovery(
            path,
            tmp_path / "self-retired.json",
            action="abort",
            airflow_adapter=AirflowMetadataAdapter(),
            retired_hosts={socket.gethostname()},
        )

    plan_file = tmp_path / "retired-container-abort.json"
    rc_plan = main(
        [
            "plan-recovery",
            "--mode",
            "test",
            "--manifest",
            path,
            "--output",
            str(plan_file),
            "--recovery-action",
            "abort",
            "--airflow-metadata",
            "--retired-host",
            "retired-airflow-container-1a2b3c",
        ]
    )
    assert rc_plan == 0
    saved_plan = json.loads(plan_file.read_text())
    wp = saved_plan["stopped_evidence"]["worker_processes"]
    assert wp["kind"] == "retired_container_host"
    assert wp["retired_hostname"] == "retired-airflow-container-1a2b3c"

    # Applying without --retired-host must refuse because live re-verification cannot match pinned evidence
    with pytest.raises(ValueError, match="same-host"):
        apply_recovery(plan_file, saved_plan["plan_hash"], airflow_adapter=AirflowMetadataAdapter())

    rc_abort = main(
        [
            "abort",
            "--mode",
            "test",
            "--plan",
            str(plan_file),
            "--plan-hash",
            saved_plan["plan_hash"],
            "--airflow-metadata",
            "--retired-host",
            "retired-airflow-container-1a2b3c",
        ]
    )
    assert rc_abort == 0
    assert load_manifest(path).status == "aborted"
    lease = RunLease("test")
    lease.acquire("after-container-replacement")
    lease.release("after-container-replacement")
    lease.close()
