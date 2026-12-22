"""Isolated test only. Temporarily stops this Compose project's broker and restarts it."""
from pathlib import Path
import json
import subprocess
import time
from bench import RUN, submit, completed

root = Path(__file__).resolve().parents[1]


def compose(*args, **kwargs):
    return subprocess.run(["docker", "compose", *args], cwd=root, check=True, **kwargs)


def sql(statement):
    result = compose("exec", "-T", "db", "sh", "-c",
                     'MYSQL_PWD="$MYSQL_PASSWORD" mysql -u hub -N experiments',
                     input=statement+";\n", capture_output=True, text=True)
    return result.stdout.strip()


if __name__ == "__main__":
    try:
        compose("stop", "mq")
        code, job = submit(RUN)
        assert code == 202
        job_id = job["id"]
        pending = f"SELECT COUNT(*) FROM outbox WHERE job_id='{job_id}'"
        time.sleep(1)
        assert sql(pending) == "1"
    finally:
        compose("up", "-d", "--wait", "mq")
    first = completed(job_id)
    assert first["attempt"] == 1
    # Force a second publish of the same job after its result is committed.
    sql(f"INSERT INTO outbox(event_id,job_id) VALUES(UUID(),'{job_id}')")
    for _ in range(60):
        if sql(pending) == "0":
            break
        time.sleep(.5)
    assert sql(pending) == "0"
    time.sleep(1)
    queue = compose("exec", "-T", "mq", "rabbitmqctl", "-q", "list_queues",
                    "name", "messages_ready", "messages_unacknowledged",
                    capture_output=True, text=True).stdout
    assert any(line.split() == ["hub.compute","0","0"] for line in queue.splitlines()), queue
    assert sql(f"SELECT state,attempt FROM jobs WHERE id='{job_id}'") == "SUCCEEDED\t1"
    report = dict(broker_offline_pending=1, recovered=first, duplicate_remaining=0,
                  final_attempt=1, queue=queue)
    print(report)
    (root / f"fault-{RUN}.json").write_text(json.dumps(report, indent=2))
