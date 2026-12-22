import json
import time
import uuid
import urllib.request
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

urllib.request.install_opener(urllib.request.build_opener(urllib.request.ProxyHandler({})))
endpoint = "http://127.0.0.1:8091/jobs"
payload = json.dumps(dict(key=uuid.uuid4().hex, seed=42, trials=1000000)).encode()


def submit(_):
    request = urllib.request.Request(endpoint, payload, {"Content-Type":"application/json"})
    with urllib.request.urlopen(request, timeout=10) as response:
        return response.status, json.load(response)["id"]


for _ in range(150):
    try:
        with urllib.request.urlopen(endpoint, timeout=1) as response:
            response.read()
        break
    except OSError:
        time.sleep(0.2)
else:
    raise SystemExit("请先双击启动实验服务.command")
with ThreadPoolExecutor(max_workers=20) as pool:
    results = list(pool.map(submit, range(100)))
print("HTTP", Counter(status for status, _ in results))
ids = set(task for _, task in results)
print("任务数", len(ids))
assert len(ids) == 1
url = endpoint + "/" + ids.pop()
print(url)
for _ in range(100):
    with urllib.request.urlopen(url, timeout=3) as result:
        task = json.load(result)
    if task["state"] not in ("QUEUED", "RUNNING"):
        print(task)
        break
    time.sleep(0.2)
assert task["state"] == "SUCCEEDED"
