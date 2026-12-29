from pathlib import PurePosixPath

import pytest

pytestmark = pytest.mark.unit


def test_backup_archives_owner_history_without_sweeping_other_app_state():
    from scripts.backup_docker_owner import capture_tree

    assert capture_tree("/var/lib/sentinel/captures") == PurePosixPath("/var/lib/sentinel/captures")
    assert capture_tree("/var/lib/sentinel/live/one/captures") == PurePosixPath("/var/lib/sentinel/live/one")
    for path in ("/", "/var/lib/sentinel", "/var/lib/sentinel/../private/captures", "/private/captures"):
        with pytest.raises(ValueError):
            capture_tree(path)


def test_every_job_must_write_to_the_warehouse_and_bucket_being_backed_up():
    from scripts.backup_docker_owner import validate_targets

    baseline = {"POSTGRES_HOST": "postgres", "POSTGRES_PORT": "5432", "POSTGRES_DB": "warehouse",
                "MINIO_ENDPOINT": "minio:9000", "KAFKA_BOOTSTRAP_SERVERS": "kafka:9092"}
    job = {"namespace": "docker-web", "target": {"bucket": "lake-web", "postgres_schema": "source_web"}}
    env = dict(baseline, SOURCE_JOB_NAMESPACE="docker-web", DATA_LAKE_BUCKET="lake-web", PGOPTIONS="-c search_path=source_web")
    validate_targets(baseline, [job], [env])
    for key, other in [("POSTGRES_DB", "other"), ("DATA_LAKE_BUCKET", "other"), ("PGOPTIONS", "-c search_path=wrong")]:
        with pytest.raises(ValueError):
            validate_targets(baseline, [job], [dict(env, **{key: other})])


def test_parse_airflow_conn_and_postgres_components_isolate_shared_db_airflow_schema():
    from scripts.backup_docker_owner import parse_airflow_conn, build_postgres_components
    from operations.backup import _identity

    db, schema = parse_airflow_conn(
        "postgresql+psycopg2://sentinel:secret@postgres:5432/sentinel_dw?options=-csearch_path%3Dairflow"
    )
    assert db == "sentinel_dw"
    assert schema == "airflow"

    comps = build_postgres_components("sentinel_dw", db, schema, "/opt/pg/bin")
    by_name = {c["name"]: c for c in comps}
    assert by_name["warehouse"]["exclude_schema"] == "airflow"
    assert by_name["airflow"]["schema"] == "airflow"
    # Their backup/restore identities must NOT collide even when sharing dbname='sentinel_dw'
    import os
    old_env = dict(os.environ)
    try:
        for prefix in ("POSTGRES_", "BKAIRFLOW_"):
            os.environ.update({prefix + "HOST": "127.0.0.1", prefix + "PORT": "5432", prefix + "USER": "u", prefix + "PASSWORD": "p", prefix + "DB": "sentinel_dw"})
        assert _identity(by_name["warehouse"]) != _identity(by_name["airflow"])
    finally:
        os.environ.clear()
        os.environ.update(old_env)
