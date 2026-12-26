# Data findings — Kloud Kart

- **Scope:** every raw export written by the generator (clickstream, order exports, product catalogue,
  promotion calendar, Finance's correction list), 1 Oct 2024 – 30 Sep 2026.
- **Evidence so far:**
  - **content checks** (clocks, statuses, discounts, duplicates) on the development copy (cohort
    `cohort_1`, scale 0.02, about 2% of full volume), in `notebooks/01_profile.ipynb` (cell ids such as
    **B5** below);
  - **file-level checks on the full history** (cohort `cohort_1`, scale 1.0, generated 2026-12-24:
    107,493,893 events, 9,255 Parquet files, 2.16 GB): every file's schema, row counts per source and per
    export, with `tools/inventory.py`, plus a direct count of events outside the history's dates.
  - Numbers are from the dev copy unless marked **full**. The content checks are re-run on the full
    history by the pipeline before its numbers are reported.
- **Status of fixes:** the curated pipeline is not built yet. "What I did about it" states the
  handling the pipeline will implement and the ADR that will record it; it becomes "done, verified by …"
  as each piece lands.

## Summary

The decision this data serves is next quarter's promotion budget. Marketing says flash sales pay for
themselves; Finance says the discounts cost more than they bring in. The exports, read naively,
would not settle that argument; they would **tilt it**, in both directions at once:

- Three problems are **critical** because each one alone can change the answer for many promotions:
  app order times recorded **one hour late for 14 months** (F-01), **November 2025, including
  Black Friday, exported twice** (F-02), and **"pending" being a snapshot, not a final status**, for
  about 11% of order lines (F-03).
- Four problems are **high**: the two storefront platforms record the same things differently
  (names, units, anonymous shoppers) (F-04); one flash sale's app discounts were recorded as zero (F-05);
  Finance's own correction list contains duplicates and refunds for orders that do not exist (F-06);
  and the order exports silently changed the type of the customer id, which can fail a load or corrupt
  customer ids without an error (F-07).
- Three are **medium or low**: four days of clickstream sent twice (F-08), events filed by arrival
  date instead of event date (F-09), and browsing sessions that cross midnight at the edges of the
  history and of each platform (F-10).

Every raw row is accounted for below. All rows that do not reach the curated tables are exact
duplicates or invalid corrections; no genuine event or order line is dropped.

### Who each problem flatters if missed

This is the business reading of the findings: a problem that flatters one side is a problem that can
hand the budget argument to the wrong department.

| Finding | If missed, the promotions look… | Flatters |
|---|---|---|
| F-01 App clock one hour late | **worse**: in-sale app orders slip outside the two-hour window | Finance |
| F-02 November exported twice | **better**: Black Friday 2025 revenue counted twice | Marketing |
| F-03 "Pending" treated as lost | **worse**: sales near month-end (including Black Friday) look like they never closed | Finance |
| F-04 Platform differences | **broken**: the first nine months show no views or cart adds, so their promos cannot be compared | either |
| F-05 Missing app discounts (FS2603A) | **better**: that sale looks cheaper than it was | Marketing |
| F-06 Correction list applied blindly | **worse**: discounts deducted twice, refunds deducted for orders that never existed | Finance |
| F-07 Silent order-schema change | **unknown**: customer ids become wrong or empty | either |
| F-08 Clickstream sent twice | traffic inflated for 9–12 Feb 2026 | either |
| F-09 Arrival date ≠ event date | a monthly rerun gets the month **incomplete** and keeps a slice of the next | either |
| F-10 Sessions crossing midnight at the edges | 670 events fall just before or after a period's first or last day | negligible |

## Reconciliation

Raw exports to curated tables. The "curated" rows are the expected result of the handling described
in the findings; the pipeline's actual counts replace them and must match. The **full** column comes
from the full history's file-level inventory; full-history rows marked † still need the key-level check
the pipeline runs (for example, that every re-exported line really has an earlier copy).

### Shopper events

| Stage | Dev rows | Full rows | Full delta | Reason |
|---|---|---|---|---|
| Old-platform event files (Oct 2024 – Jul 2025) | 713,521 | 35,338,244 | | dev 10 / full 30 monthly files |
| New-platform event files (Jul 2025 – Sep 2026) | 1,451,552 | 72,585,144 | | 9,199 daily and 15-minute files (full), incl. one re-send file |
| **All raw events** | **2,165,073** | **107,923,388** | | |
| Exact duplicates removed (same `event_id`, identical content) | 2,156,831 | 107,493,893 | −429,495 | F-08: events of 9–12 Feb 2026 sent a second time (dev −8,242) |
| **Curated events (expected)** | **2,156,831** | **107,493,893** | | equals the number of events the generator reports writing, in both copies |
| of which dated outside 1 Oct 2024 – 30 Sep 2026 | not counted | 583 | 0 | F-10: 113 before the start, 470 after the end; kept and flagged, not dropped |

### Order lines

| Stage | Dev rows | Full rows | Full delta | Reason |
|---|---|---|---|---|
| Order exports, old format (numeric customer id, 9 monthly exports) | 31,961 | 1,594,772 | | |
| Order exports, new format (text customer id, 16 monthly exports) | 74,062 | 3,715,518 | | F-07 |
| **All raw order lines** | **106,023** | **5,310,290** | | 25 monthly exports |
| Older copy of each re-exported November 2025 line removed | 101,727 | 5,089,479 † | −220,811 | F-02: the re-export of 5 Jan 2026 replaces the export of 2 Dec 2025 (both hold 220,811 lines); the later copy carries the final status (dev −4,296) |
| **Curated order lines (expected)** | **101,727** | **5,089,479 †** | | dev: 57,909 distinct orders |

### Reference data and corrections

| Stage | Dev rows | Full rows | Delta (dev) | Reason |
|---|---|---|---|---|
| Product catalogue | 1,200 | 1,200 | 0 | |
| Promotion calendar | 74 | 74 | 0 | no overlapping windows, every hero product exists |
| Finance correction list, raw | 35 | 1,891 | | |
| Exact duplicate correction rows removed | 33 | † | −2 | F-06: KK-1039424 line 2 and KK-1039427 line 1 appear twice |
| Corrections pointing at no existing order line | 28 | † | −5 | F-06: five "customer complaint refund" rows; quarantined, reported to Finance |
| **Corrections applied (expected)** | **28** | **†** | | dev: all for FS2603A app lines; GHS 2,209.00 of discount restored |

## Findings, ranked by risk

Severity is ranked by **danger to the promotion-budget decision**: how many promotions a problem can
distort, by how much, and whether anything would warn a reader that the number is wrong.

### F-01: App order times are one hour late from March 2025 to April 2026 — Severity: Critical

- **What it is:** every order placed through the **app** between March 2025 and April 2026 carries an
  order time **one hour later** than the moment it was placed. Web and WhatsApp orders are correct, and
  app orders are correct before and after that period. The likely cause is a payment-gateway clock or
  time-zone setting on the app channel.
- **How I detected it:** every order has a matching `purchase` event in the clickstream, recorded
  seconds before the order. I compared the order time with the last purchase event of the same order
  (**B5**). For web and WhatsApp the gap is always 0–2 minutes. For the app it is 0–2 minutes before
  March 2025 and after April 2026, and **about 3,600 seconds** in every month between.
- **Scale:** 14,524 of 57,909 orders (25% of all orders; 58% of app orders); app is 43% of all orders.
  Every promotion in a 14-month span, more than half of the history, is affected.
- **Effect on the client's number:** a flash sale lasts two hours. With the clock one hour late, about
  half of the app orders placed **during** a sale are counted **after** it, and app orders placed in the
  hour **before** the sale (at full price) are counted **inside** it. In-window orders and revenue are
  understated and the in-window discount rate looks inconsistent. Lift is **understated** for every
  flash sale in the period, which supports Finance's position. Nothing in the data flags it: the
  numbers look plausible.
- **What I did about it:** planned: subtract one hour from app order times inside the affected period,
  using the clickstream clock as the reference. Exact start and end dates will be fixed on the full
  history (first and last day on which the app gap is one hour), and the corrected and original times
  are both kept so the correction can be audited. ADR to record it.
- **Residual risk:** the boundary days. If the change happened mid-day, orders on the boundary day are
  partly affected; they are listed and checked individually on the full history.

### F-02: November 2025 was exported twice, including Black Friday — Severity: Critical

- **What it is:** the November 2025 orders appear in the regular export of **2 Dec 2025** and again in a
  re-export of **5 Jan 2026**. Every November line is in both. The copies are identical except for the
  export timestamp and, for 563 lines, the status (the re-export carries the final status).
- **How I detected it:** grouped all lines by their key `(order_id, line_no)` and counted copies
  (**B1**); 4,296 keys have two copies, and all of them are in exactly those two exports. A line-by-line
  comparison of the two copies showed which columns differ: status changed on 563 lines (pending →
  delivered 511, pending → cancelled 33, pending → returned 19); nothing else except `exported_at`.
- **Scale:** 4,296 lines (dev); **full: 220,811 lines**, both exports exactly the same size. The whole
  of November 2025, the month of **Black Friday**, the largest promotion of the year.
- **Effect on the client's number:** counted as is, November orders and revenue are **doubled**, and
  Black Friday 2025 looks about twice as successful as it was. That is the single strongest piece of
  evidence Marketing could cite, and it would be false.
- **What I did about it:** planned: for each `(order_id, line_no)`, keep only the copy from the latest
  export. That removes the duplicate and keeps the final status. ADR to record the rule (latest export
  wins), which also covers any future re-export.
- **Residual risk:** low. The rule is general; the check "no key appears twice in the curated table" runs
  after every build.

### F-03: "Pending" is a snapshot at export time, not a final status — Severity: Critical

- **What it is:** each month is exported on the 2nd of the following month. Orders placed in the last
  six days before an export are still `pending` about **70%** of the time; orders placed seven or more
  days before are **never** pending. So `pending` means "not finished when the file was written", not
  "lost". Except for November 2025 (F-02), no later export updates those lines.
- **How I detected it:** pending share by days between order and export (**B2**): about 70% for 1–6
  days, 0% from 7 days on. The November re-export confirmed what pending lines became: almost all
  delivered (511 of 563).
- **Scale:** 11,605 of 106,023 lines (11%), concentrated in the last week of every month.
- **Effect on the client's number:** if pending is treated as "not a sale", every promotion in the last
  week of a month loses most of its orders, and **Black Friday (late November) falls in that week every
  year**. Promotions look worse than they were, which supports Finance. If pending is treated as
  delivered, revenue is slightly overstated, because a small share would later be cancelled or returned.
- **What I did about it:** planned: count an order as a sale when it is **placed** (that is what a
  promotion causes), report cancelled and returned separately, and keep `pending` visible as its own
  status rather than guessing a final one. The November re-export (about 9% of pending lines cancelled
  or returned) gives the size of the uncertainty. ADR to record the definition of a sale.
- **Residual risk:** the final outcome of about 11% of lines is unknown. Revenue "net of returns" for the
  last week of each month carries that uncertainty and is labelled as such.

### F-04: The two storefront platforms record the same things differently — Severity: High

- **What it is:** the storefront moved platforms on 14 July 2025. The two eras differ in:
  - **event names**: `page_view` / `cart_add` (old) vs `view` / `add_to_cart` (new);
  - **price unit**: Ghana cedis (old) vs **pesewas**, 100× larger (new);
  - **anonymous shoppers**: an empty customer id (old) vs customer id **0** (new);
  - **time**: local wall-clock time (old) vs an exact instant in UTC (new). Ghana is UTC+0 with no
    daylight saving, so the values agree once both are read as UTC.
- **How I detected it:** event-type vocabulary per era (**A1**); event price divided by catalogue list
  price (**A6**), around 1 for old events and around 100 for new; anonymous counts (**A3**); the Parquet
  column types in the inventory.
- **Scale:** all 2,165,073 events. 223,708 old-era events with an empty customer id; 452,687 new-era
  events with customer id 0.
- **Effect on the client's number:** filtering on the new names alone gives the first nine months **zero
  views and cart adds**, so no promotion before July 2025 can be compared. Mixing units makes new-era
  prices 100× too large. Treating 0 as a customer creates a "best customer" who is really every anonymous
  visitor, and inflates unique-shopper counts.
- **What I did about it:** planned: one curated event vocabulary, one price unit (cedis), one way to say
  "anonymous" (empty), one time type; each mapping written down in the cleaning job and tested.
- **Residual risk:** low once mapped; a test fails the build if an unknown event name ever appears.

### F-05: One flash sale's app discounts were recorded as zero — Severity: High

- **What it is:** for flash sale **FS2603A** (the first flash sale of March 2026), every app order line
  shows a discount of 0, although the promo price was applied. Web and WhatsApp lines of the same sale
  are recorded correctly. Finance's correction list contains the true discounts.
- **How I detected it:** recomputed the expected discount (quantity × price × discount %) for every promo
  line and looked for promotion and channel pairs where the recorded discount is zero (**B6**): one
  pair, FS2603A on the app, 28 of 28 lines. The correction list's 28 distinct "promo discount not
  recorded on app orders" rows match exactly those lines (**C**).
- **Scale:** 28 lines, GHS 2,209.00 of discount at dev scale; about 50× that at full volume, to be
  measured.
- **Effect on the client's number:** revenue net of discount for that sale is overstated by the missing
  discount; the sale looks cheaper than it was, which supports Marketing.
- **What I did about it:** planned: apply Finance's corrections (after F-06 is handled), keeping the
  recorded value next to the corrected one so the before and after can be shown to an auditor, plus a
  reason for each corrected line (Finance's later requirement).
- **Residual risk:** low for FS2603A. A check for any other promotion and channel pair with 100% zero
  discounts runs after every build.

### F-06: Finance's correction list contains duplicates and refunds for orders that do not exist — Severity: High

- **What it is:** 35 rows, but only 28 are valid: **2 rows are exact duplicates** (KK-1039424 line 2,
  KK-1039427 line 1), and **5 "customer complaint refund" rows point at order ids that do not exist** in
  any export (KK-94277295, KK-97820888, KK-97696443, KK-92266425, KK-91950602; real order ids have a
  different number range).
- **How I detected it:** compared the row count with the distinct row count, then joined the list to
  the order lines and kept the corrections with no matching line (**C**).
- **Scale:** 7 of 35 rows (20%) in the dev copy; the full list has **1,891 rows**, to be checked the
  same way by the pipeline.
- **Effect on the client's number:** applied blindly, the duplicates deduct the same discount twice, and
  the five refunds deduct money from orders that were never placed. Promotions look worse than they were,
  which supports Finance, and it would be Finance's own list doing it.
- **What I did about it:** planned: remove exact duplicates, apply only corrections that match an order
  line, and put unmatched rows in a quarantine table with the reason, so they are visible and can be
  sent back to Finance. The question for Finance: where do these five refund order ids come from?
- **Residual risk:** if the five refunds are real (for example from another sales system), the revenue
  they represent is missing. Listed under "Could not verify".

### F-07: The customer id in the order exports silently changed type — Severity: High

- **What it is:** order exports up to 2 Jul 2025 store `customer_id` as a number (`1234`); exports from
  2 Aug 2025 store it as text (`C0001234`). Same customers, different format.
- **How I detected it:** the inventory groups every file by its Parquet schema and found two schemas
  among the 25 order exports (9 numeric, 16 text). All 74,062 new-format values match the pattern
  `C` + 7 digits (**B0**), so the conversion is safe.
- **Scale:** every order line; **full:** the same 9 / 16 split of the 25 exports, 1,594,772 lines in the
  old format and 3,715,518 in the new.
- **Effect on the client's number:** reading all exports with one schema either fails, or (worse) a
  count still succeeds, because a count only reads file summaries. **I demonstrated this (cell 2b): a
  count with the wrong schema returned 74,062 rows without error; the failure only appeared when the
  column itself was read.** A pipeline that "checked the row count" would pass. A blind text-to-number
  conversion would turn every new id into an empty value, and per-customer results would quietly break.
- **What I did about it:** planned: read each era with its own explicit schema, check every file's
  schema against the expected one **before** loading (fail loudly on anything unknown), and convert
  `C0001234` to `1234` only after checking that every value has that shape.
- **Residual risk:** low; the up-front schema check also guards against the next unannounced change.

### F-08: Four days of clickstream were sent twice — Severity: Medium

- **What it is:** events from 9–12 Feb 2026 were delivered normally and then **again** in a re-send file
  (`ingest_date=2026-02-16/part-00001-resend.parquet`).
- **How I detected it:** counted copies per `event_id` (**A4**): 8,242 ids appear twice; one copy sits in
  the normal folders (10–15 Feb), the other in the re-send file; every pair is identical in every column.
  The reconciliation confirms it: events on disk minus events generated = 8,242 = the re-send file.
- **Scale:** 8,242 events (0.4%) in dev; **full: 429,495 events (0.4%)**, exactly the size of the
  re-send file, concentrated in four days.
- **Effect on the client's number:** views and cart adds for those days are inflated. If those days serve
  as "ordinary days" for comparison, the baseline is too high and lift too low; if a promotion falls in
  them, its traffic is overstated and its conversion understated.
- **What I did about it:** planned: keep one copy per `event_id`. Duplicates are removed only when all
  columns are identical; a pair that differs fails the build for investigation.
- **Residual risk:** low.

### F-09: Events are filed by arrival date, not by the date they happened — Severity: Medium

- **What it is:** new-platform events are filed in daily folders by **arrival** date. Most arrive the same
  day, but 157,084 arrive a day late, 21,133 two days late, 5,373 three days late (and the re-send, F-08,
  up to seven). Old-platform monthly files contain 3,214 events from the previous month.
- **How I detected it:** days between event time and the folder's date (**A5**).
- **Scale:** about 13% of new-platform events are filed under a later day.
- **Effect on the client's number:** the brief asks for reprocessing a single month. Selecting a month by
  **folder** misses that month's late events and picks up events of the previous month. A month's
  numbers would then depend on when the job ran. The most recent few days of any extract are also
  incomplete until late events arrive.
- **What I did about it:** planned: the curated tables are organised by **event** date, and a month's
  reprocess reads the folders of that month **plus the following days** to catch late arrivals. ADR to
  record the table layout.
- **Residual risk:** an event arriving more than the allowed number of days late is missed by a monthly
  rerun (it is still picked up by a full rebuild). The maximum lateness is measured on the full history
  and the margin set above it.
- **Update 2026-12-26, measured on the full history (silver, after identical re-sends were removed):**

  | New platform, days late | Events | Share |
  |---|---|---|
  | 0 | 62,906,408 | 87.18% |
  | 1 | 7,927,800 | 10.99% |
  | 2 | 1,054,617 | 1.46% |
  | 3 | 266,787 | 0.37% |
  | 4 | 37 | 0.00% |
  | 5 or more | 0 | 0% |

  By month: 99.52% of new-platform and 99.55% of old-platform events arrive in the month they
  happened; the rest (345,611 and 158,061) arrive in the **next** month, never later. Re-sent copies
  (F-08) arrive up to seven days after the first copy, which is always kept, so a missed late copy
  changes only the copy count, not the events. Order lines: 95.66% are exported on the 2nd of the
  following month; 4.34% (220,811 lines, all November 2025) came again in the 5 January 2026
  re-export (F-02), so an order month cannot be found from export dates alone.
  **Margin set:** a month's event reprocess reads that month's arrivals plus the first **7 days** of the
  next month (the latest real event is 4 days late; 7 also covers the re-sends).

### F-10: Browsing sessions that cross midnight at the edges of the history and of each platform — Severity: Low

- **What it is:** a few events fall just outside the dates they "should" have: sessions that were still
  running at midnight when a period began or ended.
  - **113 events on 30 Sep 2024, 23:19–23:59**, before the history starts (filed in a `month=09` folder,
    and in the October files);
  - **470 events on 1 Oct 2026, up to 00:25**, after the history ends;
  - **87 events on 13 Jul 2025 from 23:16**, on the cut-over weekend, just before the new platform's
    first day.
- **How I detected it:** first and last event time per era on the dev copy (**A2**) showed the end; the
  full-history inventory found two folders the dev copy did not have (`year=2024/month=09`,
  `ingest_date=2025-07-13`), and a direct count of event times outside the expected dates gave the
  figures above. A 2% sample shows about 2 of those 113 events, and here showed none: rare edge cases only
  appear in the full data.
- **Scale (full):** 670 events of 107 million (0.0006%).
- **Effect on the client's number:** negligible for promotions; it matters for exact day totals, for
  which day the cut-over weekend's events belong to, and for "every row reconciles".
- **What I did about it:** planned: keep them (they are genuine), flag events outside 1 Oct 2024 –
  30 Sep 2026, and state the rule: promotion and daily reporting cover 1 Oct 2024 – 30 Sep 2026 by event
  date; the cut-over days stay excluded from "ordinary days".
- **Residual risk:** none.

## Looked wrong, is not wrong

| Apparent problem | Why it looks wrong | Why it is actually fine |
|---|---|---|
| Almost no events on 12–13 Jul 2025 | Two days with (nearly) zero traffic in a busy storefront | The platform cut-over weekend: old platform ends 11 Jul, new starts 14 Jul (**A2**). 12 July has no events at all; 13 July has only 87 (full), all after 23:16, from sessions running into the new platform's first day (F-10). Real, but these two days must be **excluded from "ordinary days"** when computing lift |
| 240 order lines with price 0 and promo code `FREEGIFT` | Free lines; the code is not in the promotion calendar | Genuine free gifts: the only zero-priced lines and the only code outside the calendar (**B3**). Not a promotion; they carry no revenue and no discount |
| Customer 100001 buys 20–200 units per line | 728 lines, 79,755 units, GHS 38.9 million gross; the next customer is GHS 137,242 | A **reseller** (business customer), not a data error. Kept. Because its large orders can land inside or outside a two-hour window by chance, promotion results are reported **with and without** it; its share of revenue is still to be measured |
| One fashion product has 13.5% of all events | A single product dominating traffic looks like a loop or a bot | The head of a normal long-tail popularity curve; the flagship smartphone is second at 10.8% (**A8**). Real behaviour. It is a performance concern (uneven work), handled in the design, not a data problem |
| Searches have no product and no price | Empty fields on every search event | A search is not about one product (**A7**) |
| Only purchase events carry an order id | Most events "missing" an order id | Only a purchase creates an order (**A7**). Every order has a purchase event; none is orphaned (**B5**) |
| New-platform events arrive 1–3 days late | Looks like missing days, then catch-up | Normal delivery delay (**A5**); handled by organising by event date (F-09) |
| Event prices below list price | Prices lower than the catalogue | Promotion prices: about 0.6–0.7 of list during sales (**A6**) |
| Flash sales last 2 hours and Black Friday 24 hours | Very different window lengths | That is the promotion design (**D**); windows never overlap and all hero products exist |

## Could not verify

- **116 promo lines whose recorded discount differs slightly from quantity × price × discount %**
  (**B6**). Probably rounding (the order system may round per unit, not per line), not yet proven. To be
  checked: size of each difference; if all are within a few pesewas, it is rounding.
- **The five unmatched refunds** (F-06): whether they belong to another system. Needs Finance's answer.
- **The reseller's share of total revenue**, and how many promotions its orders fall inside.
- **Exact start and end of the app clock problem** (F-01): established to the month; the day is set on
  the full history.
- **Whether the content findings hold at full volume.** The file-level findings are confirmed on the
  full history (F-02, F-07, F-08 and the reconciliation above). The content checks (app clock, pending,
  missing discounts, correction list) were run on the 2% dev copy only; the pipeline re-runs each of them
  on the full history before its numbers are reported.
