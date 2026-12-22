"""Needs the three Compose dependencies, with all other ExperimentHub JVMs stopped."""
import json
import os
import subprocess
import time
from pathlib import Path
import bench

root = Path(__file__).resolve().parents[1]
env = dict(os.environ)
if not env.get("HUB_PASSWORD") and (root / ".env").exists():
    for line in (root / ".env").read_text().splitlines():
        if line.startswith("HUB_PASSWORD="):
            env["HUB_PASSWORD"] = line.split("=", 1)[1]
if not env.get("HUB_PASSWORD"):
    raise SystemExit("Set HUB_PASSWORD to the Compose database password.")
java = os.getenv("JAVA", "java")
jar = root/"target/experiment-hub-1.0.jar"


def start(port):
    bench.PORT = port
    proc = subprocess.Popen([java, "-jar", str(jar),
                             "--spring.profiles.active=cluster", f"--server.port={port}",
                             "--logging.level.root=WARN"], cwd=root, env=env)
    try:
        for _ in range(300):
            if proc.poll() is not None:
                raise RuntimeError("Startup failed")
            try:
                if bench.request("GET", "/jobs")[0] == 200:
                    return proc
            except OSError:
                pass
            time.sleep(.1)
        raise TimeoutError("Service startup")
    except BaseException:
        proc.terminate()
        proc.wait()
        raise


if __name__ == "__main__":
    first = start(18092)
    try:
        status, job = bench.submit(bench.RUN, 10000000)
        assert status == 202
        for _ in range(500):
            row = bench.request("GET", "/jobs/"+job["id"])[1]
            if row["state"] == "RUNNING":
                first.kill()
                break
            time.sleep(.005)
        else:
            raise TimeoutError("Missed RUNNING state")
    finally:
        if first.poll() is None:
            first.terminate()
        first.wait()
    second = start(18093)
    try:
        result = bench.completed(job["id"])
        assert result["attempt"] == 2 and abs(result["probability"]-.5) < .01
        print(result, flush=True)
        peer = start(18094)
        try:
            time.sleep(1)
            batch = bench.batch()
        finally:
            peer.terminate()
            peer.wait(timeout=30)
        assert batch["peak"] <= 2
        report = dict(before=row, after=result, batch=batch)
        (root/f"takeover-{bench.RUN}.json").write_text(json.dumps(report, indent=2))
    finally:
        second.terminate()
        second.wait(timeout=30)
