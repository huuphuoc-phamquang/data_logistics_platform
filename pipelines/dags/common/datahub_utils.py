"""Shared helper for triggering the DataHub lineage/schema emitter from Airflow.

Mirrors common/spark_submit.py's pattern: exec into an already-running container
(`datahub-emitter`, see infra/docker-compose.datahub-emitter.yml) via the Docker
SDK, rather than spinning up a fresh container per run -- avoids re-installing
acryl-datahub and guessing host bind-mount paths on every DAG run.
"""

DATAHUB_EMITTER_CONTAINER = "datahub-emitter"


def run_emit_lineage() -> None:
    """Exec pipelines/datahub/emit_lineage.py inside the running datahub-emitter
    container. Requires `docker compose -f infra/docker-compose.datahub-emitter.yml
    up -d` (after the DataHub quickstart stack itself is up) -- if the container
    isn't running, this raises rather than silently skipping lineage registration.
    """
    import docker
    from docker.errors import NotFound

    client = docker.from_env()
    try:
        container = client.containers.get(DATAHUB_EMITTER_CONTAINER)
    except NotFound:
        raise RuntimeError(
            f"{DATAHUB_EMITTER_CONTAINER} container not running -- start it with "
            "`docker compose -f infra/docker-compose.datahub-emitter.yml up -d` "
            "(DataHub quickstart stack must already be up) before this task can "
            "register lineage."
        )
    exit_code, output = container.exec_run(["python", "/scripts/emit_lineage.py"], workdir="/scripts")
    print(output.decode(errors="replace"))
    if exit_code != 0:
        raise RuntimeError(f"emit_lineage.py failed (exit {exit_code})")
