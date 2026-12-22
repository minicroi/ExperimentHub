"""Run with Python 3 and Java 21 after mvn package. Uses a fresh file database."""
import json
import os
import socket
import subprocess
import tempfile
import time
import urllib.request
from pathlib import Path

jar = Path(__file__).resolve().parents[1] / "target/experiment-hub-1.0.jar"
with socket.socket() as sock:
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]


def request(path="", data=None):
    payload = json.dumps(data).encode() if data else None
    req = urllib.request.Request(f"http://127.0.0.1:{port}/jobs{path}", payload,
                                 {"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=3) as response:
        return json.load(response)


def wait_for(check):
    deadline = time.monotonic() + 45
    while time.monotonic() < deadline:
        try:
            result = check()
            if result:
                return result
        except OSError:
            pass
        time.sleep(0.02)
    raise TimeoutError("Expected state not reached")


with tempfile.TemporaryDirectory() as directory:
    for attempt in (1, 2):
        process = subprocess.Popen([os.getenv("JAVA", "java"), "-jar", str(jar),
                                    f"--server.port={port}", "--logging.level.root=WARN",
                                    "--spring.datasource.url=jdbc:h2:file:./test;MODE=MySQL;WRITE_DELAY=0"],
                                   cwd=directory)
        try:
            wait_for(lambda: request() is not None)
            if attempt == 1:
                task = request(data={"key":"restart", "seed":42, "trials":10000000})
                path = "/" + task["id"]
                wait_for(lambda: request(path)["state"] == "RUNNING")
                print("Stopping process during attempt 1", flush=True)
                process.kill()
            else:
                wait_for(lambda: request(path)["state"] == "SUCCEEDED")
                result = request(path)
                print(result)
                assert result["attempt"] == 2 and 0.49 < result["probability"] < 0.51
        finally:
            if process.poll() is None:
                process.terminate()
            process.wait(timeout=15)
