#!/usr/bin/env bash
# Measure Adwoa's Pandas script (analyst_promo_report.py) under the "laptop" limits
# of the compose service `pandas`: 2 GB memory, 2 CPUs, no swap.
#
# Usage (from the repo root, Git Bash or Linux):
#   work/tools/measure_baseline.sh <dataset> [run_label]
#     dataset    folder under /home/jovyan/data, e.g. dev or history
#     run_label  run1, run2, ... (default run1)
#
# Writes work/baseline/<dataset>_<run_label>/:
#   memory.csv  one sample a second: seconds since start, container memory (MiB):
#               current = everything charged to the container (incl. file cache),
#               anon    = the process's own memory (what Pandas holds),
#               peak    = the kernel's high-water mark since the container started
#   log.txt     everything the script printed
#   result.txt  exit code, OOM-killed flag, start/finish, wall time, peaks
#   report.csv  the script's output, if it got that far
#
# Spark must be stopped first: both containers share the machine's memory.
set -euo pipefail
export MSYS_NO_PATHCONV=1          # keep Git Bash from rewriting /home/... paths

ds="${1:?usage: measure_baseline.sh <dataset> [run_label]}"
label="${2:-run1}"
cd "$(dirname "$0")/../.."
out="work/baseline/${ds}_${label}"
name="kk-baseline-${ds}-${label}"

if docker ps --format '{{.Names}}' | grep -q -- '-spark-1$'; then
  echo "Spark is running: stop it first (docker compose stop spark)" >&2; exit 1
fi
mkdir -p "$out"
docker rm -f "$name" >/dev/null 2>&1 || true

t0=$(date +%s.%N)
docker compose --profile baseline run -d --name "$name" pandas \
  /home/jovyan/baseline/analyst_promo_report.py \
  --data "/home/jovyan/data/${ds}" \
  --out "/home/jovyan/work/baseline/${ds}_${label}/report.csv" >/dev/null
echo "started $name on dataset '$ds' at $(date -u +%H:%M:%S) UTC"

echo "t_s,current_mib,anon_mib,peak_mib" > "$out/memory.csv"
while [ "$(docker inspect -f '{{.State.Running}}' "$name" 2>/dev/null)" = "true" ]; do
  t=$(awk -v a="$(date +%s.%N)" -v b="$t0" 'BEGIN{printf "%.1f", a-b}')
  docker exec "$name" sh -c 'echo $(cat /sys/fs/cgroup/memory.current) \
      $(awk "/^anon /{print \$2}" /sys/fs/cgroup/memory.stat) \
      $(cat /sys/fs/cgroup/memory.peak)' 2>/dev/null \
    | awk -v t="$t" '{printf "%s,%.0f,%.0f,%.0f\n", t, $1/1048576, $2/1048576, $3/1048576}' \
    >> "$out/memory.csv" || true
  sleep 1
done
t1=$(date +%s.%N)

docker logs "$name" > "$out/log.txt" 2>&1 || true
{
  docker inspect -f 'exit_code={{.State.ExitCode}}
oom_killed={{.State.OOMKilled}}
started={{.State.StartedAt}}
finished={{.State.FinishedAt}}' "$name"
  awk -v a="$t1" -v b="$t0" 'BEGIN{printf "wall_s=%.1f\n", a-b}'
  awk -F, 'NR>1{if($3>a)a=$3; if($4>p)p=$4} END{printf "peak_anon_mib=%d\npeak_kernel_mib=%d\nsamples=%d\n", a, p, NR-1}' "$out/memory.csv"
} > "$out/result.txt"
docker rm "$name" >/dev/null

echo "--- result ($out)"; cat "$out/result.txt"
echo "--- last lines printed by the script"; tail -n 5 "$out/log.txt"
