"""Helper used by the DAGs: run a shell command inside the spark-client container."""
import os

import docker

CONTAINER = os.getenv("SPARK_CLIENT_CONTAINER", "credit-hadoop-spark-client-1")


def run_in_spark_client(cmd, workdir="/workspace", env=None):
    api = docker.from_env().api
    full = f"cd {workdir} && {cmd}"
    print(f"[airflow] running in {CONTAINER}: {cmd}")
    exec_id = api.exec_create(CONTAINER, ["bash", "-c", full], environment=env or {})["Id"]
    for chunk in api.exec_start(exec_id, stream=True):
        print(chunk.decode(errors="replace"), end="")
    code = api.exec_inspect(exec_id)["ExitCode"]
    if code != 0:
        raise RuntimeError(f"command exited with code {code}: {cmd}")
