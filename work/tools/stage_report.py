"""Slowest stages of a finished Spark run, from the history server's REST API.

Usage (history server running: docker compose --profile history up -d spark-history):
  python work/tools/stage_report.py                 # list recent runs
  python work/tools/stage_report.py <app-id> [N]    # the N slowest stages of one run (default 12)

Per stage: wall time (first task start to last task end), tasks, task time spread
(median / max), rows and bytes in, shuffle written and read, spill, and the job description
it belongs to (silver sets one per step). Read-only.
"""
import json
import statistics
import sys
import urllib.request
from datetime import datetime

API = "http://localhost:18080/api/v1"


def get(path):
    with urllib.request.urlopen(f"{API}/{path}") as r:
        return json.load(r)


def ts(s):
    return datetime.strptime(s[:23], "%Y-%m-%dT%H:%M:%S.%f")


def mb(b):
    return f"{b / 1e6:,.0f}"


def main():
    if len(sys.argv) < 2:
        for a in get("applications?limit=15"):
            at = a["attempts"][0]
            print(f"{a['id']}  {a['name']:20} {at['duration'] / 1000:8.0f}s  {at['startTime'][:19]}")
        return
    app, n = sys.argv[1], int(sys.argv[2]) if len(sys.argv) > 2 else 12
    base = f"applications/{app}"
    jobs = get(f"{base}/jobs")
    job_of = {s: j for j in jobs for s in j["stageIds"]}
    stages = [s for s in get(f"{base}/stages?status=complete") if s.get("firstTaskLaunchedTime")]
    for s in stages:
        s["_wall"] = (ts(s["completionTime"]) - ts(s["firstTaskLaunchedTime"])).total_seconds()
    total = sum(s["_wall"] for s in stages)
    print(f"{app}: {len(jobs)} jobs, {len(stages)} stages, {total:,.0f}s of stage wall time\n")
    print(f"{'stage':>5} {'wall s':>7} {'tasks':>6} {'med s':>6} {'max s':>6} {'rows in':>13} "
          f"{'MB in':>7} {'shufW MB':>8} {'shufR MB':>8} {'spill MB':>8}  job: description")
    for s in sorted(stages, key=lambda s: -s["_wall"])[:n]:
        tasks = get(f"{base}/stages/{s['stageId']}/{s['attemptId']}/taskList?length=100000")
        d = [t["duration"] / 1000 for t in tasks if "duration" in t]
        job = job_of.get(s["stageId"], {})
        desc = (job.get("description") or job.get("name", ""))[:60]
        print(f"{s['stageId']:>5} {s['_wall']:>7.0f} {s['numTasks']:>6} {statistics.median(d):>6.1f} "
              f"{max(d):>6.1f} {s['inputRecords']:>13,} {mb(s['inputBytes']):>7} "
              f"{mb(s['shuffleWriteBytes']):>8} {mb(s['shuffleReadBytes']):>8} "
              f"{mb(s['memoryBytesSpilled'] + s['diskBytesSpilled']):>8}  {job.get('jobId', '?')}: {desc}")


if __name__ == "__main__":
    main()
