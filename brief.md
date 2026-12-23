Instructions

Before Kloud Kart watches its shoppers live, Nana Adjei needs to know what the last two years of promotions actually did. Her analyst's report script dies on the laptop long before it answers. The work isn't "port the script to Spark." It's finding out whether this job needs distributed processing at all, proving the answer with measurements rather than opinions, and leaving behind a curated history that can be corrected, queried and trusted after you've gone, on ordinary hardware with no cloud budget.

Background

Kloud Kart is a Ghana-based e-commerce retailer selling phones and accessories, appliances, fashion and groceries. Two years of storefront activity sit on a shared drive as Parquet exports that nobody has queried end to end.

- Order volume: roughly 4,000 orders a day today, up from about 2,600 two years ago, and expected to roughly triple within a year.

- Promotions: several two-hour flash sales a month, plus a Black Friday each year. A flash sale brings a large share of a normal day's traffic into its two-hour window.

- The history covers 1 October 2024 to 30 September 2026: every shopper event (views, searches, cart adds, wishlists, purchases) and every order line, as the storefront and the order system exported them. The storefront moved to a new platform in mid-2025; the history spans both.

- The live shopper pipeline (Module 5B) comes next and will read what you build. Nana has been burned by work redone from scratch and doesn't want a curated history that has to be rebuilt the first time something changes.

Problem Statement

Marketing says flash sales pay for themselves. Finance says the discounts cost more than they bring in. Nana has to decide next quarter's promotion budget and wants evidence, not two confident departments. Adwoa, her analyst, wrote a Pandas script that answers the question per promotion; it worked on a few months of data, and on the full history it is killed for running out of memory on her laptop before it prints a line. Someone has already suggested renting a cluster. Someone else says a bigger laptop would do. Nana wants to know which, if either, is true.

She wants:

- A curated, queryable history of every shopper event and order line, cleaned once and trusted by everyone, that Adwoa can query with SQL.

- For every promotion: views, cart adds, purchases, orders and revenue net of discount inside its window, compared with the same window on comparable ordinary days, so the lift is visible, not assumed.

- Finance's correction list applied, with the ability to show the numbers before and after the correction when an auditor asks.

- A full rebuild of the curated history in under 20 minutes on the lab machine, and one month reprocessed in under 3 minutes without touching the others, measured, not estimated.

- A straight answer on whether Kloud Kart needs distributed processing for this at today's volume and at triple it, and what the cheaper alternative would have been.

Part-way through, the requirements move, as they do. Once your first build is working, Adwoa will tell you that most of her questions now look at the last 90 days, by day and by category, and Finance will want every corrected line to say why it was corrected. Both changes land on the tables you already have, without rebuilding two years of history.

Resources Given

A resources folder with the environment and the history generator:

generate_history.py the two-year export for your

cohort (--scale for a small development copy)

analyst_promo_report.py Adwoa's Pandas script, as is

docker-compose.yml Jupyter + Spark 4.1 (local mode), Iceberg runtime, Spark

UI, history server, and the 2 GB "laptop" service

spark-defaults.conf Iceberg catalog "lake" setup

.env.example variables to copy into .env

README.md how to start and generate

You will be told which cohort to run the generator under; the cohort name is the seed, so your history is yours and reproducible. The generator writes clickstream and order exports, a product catalogue, marketing's promotion calendar and Finance's correction list. The ADR, data findings, memo, improvement and measurement templates are in shared Resources/templates.md.

The exports are messy on purpose and contain undocumented problems. Finding, documenting and proving your pipeline copes with them is graded; not everything that looks wrong actually is.

Constraints

- Ordinary hardware, no cloud budget. Every measurement you report is taken inside the provided containers with their pinned limits: 4 CPUs and 6 GB for Spark, 2 GB and 2 CPUs for the Pandas baseline. Numbers taken with the limits raised don't count.

- Built-in DataFrame and Spark SQL functions on the hot path. No Python UDFs, including pandas UDFs, over the events or order lines. Every source is read with an explicit schema; no schema inference and no schema merging on the raw exports.

- The raw exports are evidence. Never modify, move or delete anything the generator wrote; everything you produce goes into the Iceberg catalog lake or your own folders.

- The curated history is stored as Apache Iceberg tables. Plain Parquet folders are allowed for your experiments, not for what Adwoa queries.

- Nana's numbers must reconcile: every raw row is accounted for, from the exports to the curated tables, with the reason for every row that doesn't make it through.

- Claims about performance are backed by evidence from a real run: timings you can reproduce, and Spark UI or history-server evidence (stages, shuffle, spill, task skew) for any claim about why something is slow or fast.

- No secret is written down anywhere except your own .env, which is never committed.

Deliverables

- Data diagnosis (data_findings.md): every problem found, how you detected it, and its effect on Nana's promotion numbers if uncaught, ranked by danger to the decision. Reconcile every row from the exports to the curated tables, and list what looked wrong but isn't.

- A working pipeline: PySpark batch jobs that rebuild the curated Iceberg tables end to end from the generator's output and your .env, a command that reprocesses a single month on its own, the promotion-performance table Nana asked for, and a table-maintenance job.

- Decision notes (4-6 ADRs in decisions/), at minimum: whether distributed processing is justified at this volume and at triple it, tested against at least one single-machine alternative you actually ran; the layout of the curated tables (partitioning, file size, compression); how duplicates and corrections are applied; and how you dealt with uneven work across tasks.

- A measurement report (runtime_report.md, using the shared measurement template): where and why the Pandas baseline fails, with peak memory and the largest scale it survives; the same job in Spark with UI evidence; your tuning steps (partitioning, shuffle settings, adaptive query execution) as before/after rows; your file-layout experiments (file count, file size, compression, partitioning) with their effect on runtime and bytes scanned; and whether the 20 minutes and 3 minutes targets held.

- A one-page memo to Nana, business language, no tool names: what the promotions actually did, whether she needs to pay for a cluster, what the corrections changed, and what you couldn't verify.

- One improvement beyond the brief, built and justified by what it's worth to Nana, Adwoa or the Module 5B pipeline that will read your tables.

Incident Drill

Batch jobs fail in the middle of the night, and the person who wrote them is rarely the one who gets the call. Before the drill, write runbooks/recovery.md: how to tell whether a run finished, how to recover from a failed one, how to re-run one month safely, and how to roll a table back to a known-good version.

During the lab, unannounced, your instructor will do two things to your environment:

- Stop one of your jobs part-way through a write to a curated table. Show, from the table's own history, what state it was left in and whether Adwoa could have seen a half-written result; recover to the correct result using your runbook; and clean up whatever the failed run left behind.

- Change a column in a new export dropped beside the history. Your pipeline must either handle the change correctly or stop loudly with a clear message; silently producing wrong numbers is the failure being tested.

For each drill, write a blameless post-mortem in postmortems/ within a day: timeline, impact on Nana's numbers, how it was detected, what the runbook got right and wrong, contributing factors, and the follow-up actions you took. Update the runbook with what you learned.