# Module 5A resources: Kloud Kart history lab

Everything runs on your own machine in Docker. You need Docker Desktop (or
Docker Engine with Compose v2), about 8 GB of free RAM and about 12 GB of free
disk (the image is about 7 GB; the full history is a few GB).

| File | What it is |
|---|---|
| `docker-compose.yml` | JupyterLab with PySpark 4.1 (local mode), the Iceberg runtime, the Spark UI, an optional history server, and the 2 GB "laptop" for the Pandas baseline |
| `spark-defaults.conf` | Mounted into the container: loads Iceberg and defines the catalog `lake` |
| `generate_history.py` | Rebuilds the two-year export for your cohort |
| `analyst_promo_report.py` | Adwoa's Pandas script, exactly as she runs it |
| `.env.example` | Variables to copy into `.env` |

## 1. Start the environment

```bash
cp .env.example .env            # set COHORT and a JUPYTER_TOKEN of your own
docker compose up -d            # first start downloads the image and the Iceberg jar
docker compose ps               # iceberg-jar should show "exited (0)", spark "running"
```

Open `http://localhost:8888/lab?token=<your JUPYTER_TOKEN>`. While a Spark
session is running, its UI is at `http://localhost:4040` (a second session at
the same time gets 4041). If a port is taken on your machine, change it in `.env`.

The Spark container is pinned to 4 CPUs and 6 GB of memory with no swap. Don't
change the limits: your measurements have to be comparable with everyone else's.

## 2. Generate the history

Run the generator inside the container, so it writes straight into the data
volume:

```bash
# a small copy for development (a few minutes)
docker compose exec spark bash -c 'python /home/jovyan/tools/generate_history.py --cohort "$COHORT" --out /home/jovyan/data/dev --scale 0.02'

# the full two-year history (allow 20-40 minutes)
docker compose exec spark bash -c 'python /home/jovyan/tools/generate_history.py --cohort "$COHORT" --out /home/jovyan/data/history'
```

`$COHORT` is read inside the container from your `.env`: set it to the cohort
name you were given, exactly. The same cohort and scale always produce the
same data. The output folder must not already contain anything.

## 3. Where things live

| Path in the container | Stored in | What goes there |
|---|---|---|
| `/home/jovyan/work` | `./work` on your disk | your code, notebooks, ADRs and reports |
| `/home/jovyan/data` | Docker volume `kk-data` | the generated exports (treat as read-only) |
| `/home/jovyan/lake/warehouse` | Docker volume `kk-lake` | the Iceberg catalog `lake` |
| `/home/jovyan/lake/spark-events` | Docker volume `kk-lake` | Spark event logs |

The data and warehouse live in volumes, not in `./work`, because bind-mounted
folders are slow for thousands of files on Windows and macOS, and that
slowness would end up in your measurements. Browse them in JupyterLab's
terminal or with `docker compose exec spark bash`.

## 4. Run a batch job

For anything you time, submit a script rather than running notebook cells:

```bash
docker compose exec spark spark-submit /home/jovyan/work/jobs/<your_job>.py
```

`spark-defaults.conf` sets up Iceberg, the `lake` catalog, 4 GB of driver
memory and event logging. It deliberately leaves every performance setting at
Spark's default. Set those in your own code.

To see the UI of a job that has already finished:

```bash
docker compose --profile history up -d spark-history
# then http://localhost:18080
```

## 5. Run the Pandas baseline

```bash
docker compose --profile baseline run --rm pandas
echo $?     # 137 means the kernel killed it for running out of memory
```

It runs Adwoa's script against `/home/jovyan/data/history` with 2 GB of memory
and 2 CPUs, and writes `work/baseline_report.csv` if it gets that far. To point
it at another generated copy, for example the dev one:

```bash
BASELINE_DATASET=dev docker compose --profile baseline run --rm pandas
```

Watch its memory from another terminal with `docker stats`.

## 6. Reset

```bash
docker compose down        # stop; keeps the data, the warehouse and the jar
docker compose down -v     # also deletes the generated data and the warehouse
```
