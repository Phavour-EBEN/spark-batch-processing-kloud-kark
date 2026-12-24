# Runtime report

Status: Part 1 (the Pandas baseline, "before") is measured. Parts 2–4 (Spark job, tuning,
file layout) get filled in as the pipeline is built.

## Target

- Full rebuild of every curated table from the raw exports: **under 20 minutes**.
- Reprocess of one month: **under 3 minutes**.
- Both measured inside the provided containers with their pinned limits:
  Spark 4 CPUs / 6 GB, Pandas baseline 2 CPUs / 2 GB with no swap.
- Part 1 asks a narrower question first: how far does the analyst's current single-machine
  script (`analyst_promo_report.py`) get, and why does it stop?

## Method

**Hardware.** Laptop with an Intel Xeon E-2176M (6 cores, 12 threads, 2.7 GHz), 16 GB RAM,
Windows 11, Docker Desktop (engine 28.3.3). The baseline runs in the compose service `pandas`:
`cpus: 2`, `mem_limit: 2g`, `memswap_limit: 2g` (no swap), data mounted read-only. The Spark
container was stopped during every baseline run, so the two never compete.

**What was timed.** Wall clock from `docker compose run` starting the container until the
container exited, taken by the host script. The analyst's script also prints its own
"loaded … in Ns" and "wrote … in Ns" lines; these are quoted where useful.

**What was measured for memory.** The container's own Linux memory counters (cgroup v2):
- `memory.stat anon`: memory the Python process itself holds, sampled about every 2 s;
- `memory.peak`: the kernel's high-water mark for the container, which includes file cache.

The sampler can miss a short spike between two readings; `memory.peak` cannot. Where the two
disagree, the kernel number is the upper bound. "Killed" means exit code 137 with Docker
reporting `OOMKilled=true`: the kernel stopped the process when it asked for more than 2 GB.

**Data.** The cohort's own generator output (`--cohort cohort_1`) at several scales, all with
the same 25 months, the same ~9,225 files and the same structure: only the rows per file change.

| Dataset | Scale | Events | Order lines |
|---|---|---|---|
| dev | 2% | 2,165,073 | 106,023 |
| scale_0p025 | 2.5% | 2,701,380 | 133,211 |
| scale_0p03 | 3% | ≈3.22M | not reached |
| scale_0p05 | 5% | ≈5.38M | not reached |
| history | 100% | 107,923,388 on disk | not reached |

Event counts for 3% and 5% come from the generator's log; the script died before counting.

**Runs.** dev: 3 runs (to check repeatability). Every other size: 1 run. Runs were cold for
the container (fresh container each time); the host's file cache was not flushed.

**How to reproduce.** From the repo root (Git Bash or Linux):

```bash
# generate a scaled copy (Spark container running), into a new folder
MSYS_NO_PATHCONV=1 docker compose exec -T spark sh -c \
  'python /home/jovyan/tools/generate_history.py --cohort "$COHORT" --out /home/jovyan/data/scale_0p025 --scale 0.025'
docker compose stop spark
# measure the baseline on it: writes work/baseline/<dataset>_<label>/
work/tools/measure_baseline.sh scale_0p025 run1
```

Each run folder holds `memory.csv` (the memory curve), `log.txt` (the script's output),
`result.txt` (exit code, OOM flag, wall time, peaks) and, when it finished, `report.csv`.

## Results

### Part 1: Pandas baseline (analyst's script, 2 CPUs / 2 GB)

| Scenario | Runs | Median | p95 | Worst | Peak memory (kernel, of 2,048 MiB) | Outcome |
|---|---|---|---|---|---|---|
| dev, 2%, 2.17M events | 3 | 134 s | n/a (3 runs) | 278 s | 1,485 – 1,738 MiB | finished, report written |
| 2.5%, 2.70M events | 1 | 81 s | — | 81 s | 1,788 MiB (87%) | finished, report written |
| 3%, ≈3.22M events | 1 | — | — | killed at 71 s | limit reached | **killed (137)**, no output |
| 5%, ≈5.38M events | 1 | — | — | killed at 71 s | limit reached | **killed (137)**, no output |
| full history, 107.9M events | 1 | — | — | killed at 63 s | limit reached | **killed (137)**, no output |

**Largest scale it survives: 2.5% (2.70M events). It fails at 3% (3.22M events).**
The breaking point lies between 2.7M and 3.2M events, i.e. **about 2.5–3% of today's history**.
At 3× today's volume that is under 1%.

#### Where and why it fails

The memory curves show two different ways of failing, both caused by the script's design.

1. **Small copies (2% – 5%): the copies, not the reading.** While the ~9,200 files are read
   one by one, memory stays low (about 200 MiB at 2–5%). When reading ends, the script glues
   the pieces into one table (`concat`), converts the timestamps and joins the product
   catalogue (`merge`). Each of these steps makes a full new copy while the old one is still
   held. On the dev copy memory jumps from ≈270 MiB to ≈1,100 MiB in 12 seconds at this
   point; at 3% and 5% the same jump goes past 2 GB and the kernel kills the process.

   | Seconds (3% run) | 0–45 | 45–50 | 50–64 | ~70 |
   |---|---|---|---|---|
   | Process memory | 63 → 202 MiB | → 518 MiB | → 1,547 MiB | 1,733 MiB, then killed |
   | Script step | reading files | `concat` | timestamps + `merge` | |

2. **Full history: it never finishes reading.** At full size each file is ~50× larger, so the
   list of pieces alone climbs at about 40 MiB per second and reaches the 2 GB limit after
   ≈46 s, while the script is still printing `reading 9,229 files …`. It is killed at ≈61 s
   holding only a small fraction of the events. Removing the copies would not save it: the
   raw events themselves do not fit.

**Why so much memory.** The script loads all ~12 columns of every event. Text columns become
one Python object per value. On the dev copy that is roughly 550–800 bytes per event in
memory, against ≈20 bytes per event on disk (compressed Parquet) and ≈46 bytes per event in
Spark's columnar cache (measured in the profiling notebook: 100 MB for the same 2.17M events).

**Where the time goes when it does finish.** On the dev copy, loading takes ≈96% of the run
(72 of 75 s in run 1), mostly opening 9,198 small files one at a time; the loop over the
74 promotions takes about 3 s.

#### What its output says when it does finish (dev copy)

The point of the baseline is runtime, but its report also confirms the data findings:
43 of 74 promotions (every one from August 2025 on) show 0 views and 0 cart adds because the
script only counts the old app's event names (F-04); FS2603A's revenue (GHS 17,098) still
includes the missing app discount (F-05); the November double export (F-02) is not removed.
Its numbers are not usable for the budget decision even where it runs.

### Part 2: Spark job

To be measured: full rebuild and one-month reprocess, with Spark UI evidence.

| Scenario | Runs | Median | p95 | Worst | Target met? |
|---|---|---|---|---|---|
| Full rebuild | | | | | < 20 min |
| One-month reprocess | | | | | < 3 min |

## Before / after

Filled in during tuning (partitioning, shuffle settings, adaptive query execution) and the
file-layout experiments (file count, file size, compression, partitioning).

| Query / stage | Before | After | Change |
|---|---|---|---|
| Promotion report, full history | Pandas: killed after 63 s, no output | | |

## Caveats

- **Timing on the dev copy is noisy.** The same run took 80 s, 134 s and 278 s with
  identical output. The host was busy (≈39% CPU with none of our containers running: browser,
  Explorer, Docker Desktop and others), and the baseline container only has 2 CPUs to
  compete with. Memory is not affected by this noise; time is. Timed Spark runs will be taken
  with the host as quiet as possible and report median and worst.
- **The sampler may itself cost time.** Each sample runs `docker exec` inside the 2-CPU
  container. Not yet measured how much this slows the script; a run without the sampler
  would settle it.
- **The sampled peak underestimates.** Readings every ~2 s miss short spikes during
  `concat`/`merge`. The kernel high-water mark is reported as the upper bound; it also counts
  file cache, which Linux can give back under pressure, so the true need lies between the two.
- **Breaking point is a range, not a number.** One run per failing size; memory does not grow
  in a straight line with data size. 2.5% passed with ≈260 MiB to spare, so a busier machine
  could fail it too.
- **Full-history progress at the kill is an estimate.** The script prints nothing while
  reading, so "a small fraction of events" is inferred from memory per event, not counted.
- **Host file cache was warm** for repeated runs; reading from a cold disk would be slower,
  not lighter on memory.
