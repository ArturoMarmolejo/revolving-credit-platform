"""Helper used by the DAGs: run a shell command inside the spark-client container."""
import os
from collections import deque

import docker

CONTAINER = os.getenv("SPARK_CLIENT_CONTAINER", "credit-hadoop-spark-client-1")
NOISE = (" INFO ", " WARN ", "WARNING:") # Spark / library chatter we do not want in the error
TAIL_LINES = 15


def run_in_spark_client(cmd, workdir="/workspace", env=None):
    api = docker.from_env().api
    full = f"cd {workdir} && {cmd}"
    print(f"[airflow] running in {CONTAINER}: {cmd}")
    exec_id = api.exec_create(CONTAINER, ["bash", "-c", full], environment=env or {})["Id"]

    tail = deque(maxlen=TAIL_LINES)  # last useful lines of output
    pending = ""
    for chunk in api.exec_start(exec_id, stream=True):
        text = chunk.decode(errors="replace")
        print(text, end="")
        pending += text
        *lines, pending = pending.split("\n")
        tail.extend(l for l in lines if l.strip() and not any(n in l for n in NOISE))
    if pending.strip() and not any(n in pending for n in NOISE):
        tail.append(pending)

    code = api.exec_inspect(exec_id)["ExitCode"]
    if code != 0:
        raise RuntimeError(
            f"command exited with code {code}: {cmd}\n--- last output ---\n" + "\n".join(tail)
        )
