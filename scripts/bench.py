"""Run on an isolated ExperimentHub instance started with --hub.benchmark=true."""
import http.client
import json
import statistics
import threading
import time
import uuid
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

PORT = 18091
RUN = uuid.uuid4().hex[:12]


def request(method, path, data=None):
    conn = http.client.HTTPConnection("127.0.0.1", PORT, timeout=15)
    try:
        conn.request(method, path, json.dumps(data) if data else None,
                     {"Content-Type": "application/json"})
        response = conn.getresponse()
        return response.status, json.loads(response.read())
    finally:
        conn.close()


def submit(key, trials=500000):
    return request("POST", "/jobs", dict(key=key, seed=42, trials=trials))


def completed(job_id):
    for _ in range(600):
        status, job = request("GET", "/jobs/" + job_id)
        assert status == 200, job
        if job["state"] == "SUCCEEDED":
            return job
        time.sleep(0.1)
    raise TimeoutError(job_id)


def duplicate():
    barrier = threading.Barrier(200, timeout=15)

    def same(_):
        barrier.wait()
        return submit(RUN)

    with ThreadPoolExecutor(200) as pool:
        results = list(pool.map(same, range(200)))
    codes = Counter(code for code, job in results)
    assert codes == {202: 1, 200: 199}, codes
    ids = {job["id"] for code, job in results}
    assert len(ids) == 1 and submit(RUN, 999)[0] == 409
    job = completed(ids.pop())
    assert job["attempt"] == 1
    return dict(codes=codes, job=job)


def batch():
    start = time.perf_counter()
    with ThreadPoolExecutor(24) as pool:
        results = list(pool.map(lambda n: submit(f"{RUN}-{n}", 2000000), range(40)))
    assert all(status == 202 for status, job in results)
    ids = {job["id"] for _, job in results}
    assert len(ids) == 40
    peak = 0
    samples = 0
    while time.perf_counter() - start < 90:
        jobs = [j for j in request("GET", "/jobs")[1] if j["id"] in ids]
        samples += 1
        peak = max(peak, sum(j["state"] == "RUNNING" for j in jobs))
        if len(jobs) == 40 and all(j["state"] == "SUCCEEDED" for j in jobs):
            assert all(j["attempt"] == 1 for j in jobs)
            return dict(count=40, peak=peak, samples=samples, seconds=time.perf_counter()-start)
        time.sleep(.02)
    raise TimeoutError("batch")


def load(job, mode, repeats):
    clients = 32
    barrier = threading.Barrier(clients, timeout=30)
    path = "/jobs/" + job["id"]

    def run(_):
        conn = http.client.HTTPConnection("127.0.0.1", PORT, timeout=15)
        conn.connect()
        samples = []
        barrier.wait()
        start = time.perf_counter()
        for _ in range(repeats):
            begin = time.perf_counter()
            conn.request("GET", path, headers={"X-Benchmark": mode})
            response = conn.getresponse()
            raw = response.read()
            samples.append((time.perf_counter()-begin)*1000)
            assert response.status == 200 and json.loads(raw) == job
        end = time.perf_counter()
        conn.close()
        return start, end, samples

    with ThreadPoolExecutor(clients) as pool:
        results = list(pool.map(run, range(clients)))
    elapsed = max(r[1] for r in results)-min(r[0] for r in results)
    latencies = sorted(ms for _, _, times in results for ms in times)
    return dict(mode=mode, count=len(latencies), qps=round(len(latencies)/elapsed, 1),
                mean_ms=round(statistics.mean(latencies), 3),
                p50_ms=round(statistics.median(latencies), 3),
                p95_ms=round(latencies[int(.95*len(latencies))-1], 3))


if __name__ == "__main__":
    report = dict(run=RUN, duplicate=duplicate(), batch=batch(), clients=32, rounds=[])
    print(report, flush=True)
    modes = ["db", "redis", "local"]
    for mode in modes:
        load(report["duplicate"]["job"], mode, 40)
    for turn in range(3):
        for mode in modes[turn:] + modes[:turn]:
            result = load(report["duplicate"]["job"], mode, 1000)
            print(result, flush=True)
            report["rounds"].append(result)
    Path(__file__).with_name(f"bench-{RUN}.json").write_text(json.dumps(report, indent=2))
