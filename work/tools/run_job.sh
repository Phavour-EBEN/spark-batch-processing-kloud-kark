#!/usr/bin/env bash
# Run a pipeline job inside the Spark container, with the code version recorded.
# Usage (from the repo root, Git Bash or Linux):
#   work/tools/run_job.sh <job> <env> [extra job arguments]
#   e.g. work/tools/run_job.sh bronze dev
# env "full" reads /home/jovyan/data/history; any other env reads /home/jovyan/data/<env>.
# The code version is the current git commit, with "-dirty" if work/jobs has uncommitted
# changes, so the run log never claims a commit the code did not come from.
set -euo pipefail
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/../.."
job="${1:?usage: run_job.sh <job> <env> [args]}"
env="${2:?usage: run_job.sh <job> <env> [args]}"
shift 2
version="$(git rev-parse --short HEAD)"
[ -n "$(git status --porcelain -- work/jobs)" ] && version="${version}-dirty"
if [ "$env" = "full" ]; then data=/home/jovyan/data/history; else data="/home/jovyan/data/$env"; fi
docker compose exec -T spark spark-submit "/home/jovyan/work/jobs/${job}.py" \
  --env "$env" --data "$data" --code-version "$version" "$@" 2>&1 \
  | grep -v -E '^(WARN|INFO|Using Spark|[0-9]{2}/[0-9]{2}/[0-9]{2} )'
exit "${PIPESTATUS[0]}"
