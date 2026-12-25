# ADR-002: Count a sale when it is placed, and measure lift against the same hours on comparable ordinary days

- **Status:** Accepted (the definitions marked ◆ are business definitions; accepted on 2026-12-24 by the decision owner, to be confirmed with Nana and Finance before the memo)
- **Date:** 2026-12-24
- **Decision owner:** Data engineer (Phavour-EBEN); business definitions confirmed by Nana (Commercial) and Finance

## Context

The brief asks, for every promotion, for "views, cart adds, purchases, orders and revenue net
of discount inside its window, compared with the same window on comparable ordinary days, so
the lift is visible, not assumed". Every word of that sentence hides a choice, and the
profiling showed that the choices move the answer:

- **What is a sale?** About 11% of order lines are `pending`, almost all of them in the last
  six days before each monthly export (F-03). Black Friday falls in that week every year.
  The November re-export shows what pending lines become: 91% delivered, 9% cancelled or
  returned.
- **What time is it?** App order times are one hour late from March 2025 to April 2026
  (F-01): half of a two-hour sale's app orders fall outside its window.
- **What is a view?** The two platforms use different event names, price units and ways of
  writing "anonymous" (F-04). Counting only one platform's names gives 43 of 74 promotions
  zero views (measured on the analyst's report).
- **What is an ordinary day?** Traffic depends on the hour, the weekday and a growth trend
  over 25 months; the cut-over days 12–13 July 2025 are nearly empty; other promotion days
  are not ordinary.
- **Who is a customer?** One reseller (customer 100001) bought GHS 38.9 million gross in
  728 lines; the next-largest customer bought GHS 137,242. One of its orders landing inside a
  two-hour window by chance can outweigh the whole window.

Marketing and Finance disagree about whether promotions pay. Whichever way these choices
fall, one side will ask why. They have to be made once, written down, and applied the same
way to every promotion and every comparison day.

## Decision

A sale counts at the moment it is **placed**, whatever its later status, and its later
outcome is reported next to it; lift compares each promotion window with the **same clock
hours on the same weekday** in the surrounding weeks, on days without any promotion.

### Definitions

| Term | Definition |
|---|---|
| **Time** | Every timestamp is an instant in UTC (Ghana is UTC+0, no daylight saving). App order times inside the affected period are moved one hour earlier (F-01); the period's first and last day are set from the full history, the original time is kept next to the corrected one. The clickstream is the reference clock. |
| **Inside a window** | `start ≤ time < end`, from the promotion calendar. Events by event time; orders by (corrected) order time. |
| **View / cart add / purchase** | One vocabulary across both platforms: old `page_view` and new `view` → `view`; old `cart_add` and new `add_to_cart` → `cart_add`; `purchase` → `purchase`. An unknown event name fails the build. Prices in cedis (new platform ÷ 100). Anonymous shoppers have an empty customer id on both platforms (new platform's `0` → empty); their events count. |
| **Order** ◆ | A distinct `order_id` placed inside the window, **any status**. |
| **Revenue net of discount** ◆ | Σ (quantity × unit price − discount) over the order's lines, after Finance's corrections (ADR-003), any status. This is the headline used for lift. |
| **Outcome columns** ◆ | Next to the headline: revenue **cancelled**, **returned**, **still pending** at export, and **kept** (= headline − cancelled − returned). Pending is labelled "outcome unknown", with the November re-export's rate (≈9% later cancelled or returned) as its uncertainty. |
| **Free gifts** | `FREEGIFT` lines (price 0, not a promotion) count as lines, carry no revenue and no discount. |
| **Reseller** ◆ | Customer 100001 is excluded from the **lift** figures and included in the **revenue totals**; every promotion shows both, so the difference is visible. |
| **Scope of a window** | Everything in the store during the window (the brief's "inside its window"), because a sale's traffic also buys other things. For flash sales, the promotion's own category is shown as a second slice. |
| **Comparable ordinary day** ◆ | Same weekday, same clock hours as the window, within ±4 weeks (up to 8 days: 4 before, 4 after). Excluded: any day on which any promotion runs, the cut-over days 12–13 July 2025, and days outside 1 Oct 2024 – 30 Sep 2026. Black Friday (24 hours on a Friday) compares with whole ordinary Fridays. |
| **Baseline and lift** | Baseline = the **median** of each measure over the comparable days. Lift = window ÷ baseline − 1. The number of comparison days is shown; fewer than 4 is flagged. |

## Alternatives considered

### Alternative A: count only delivered orders as sales

- **How it would work:** revenue = delivered lines only; pending, cancelled and returned are
  not sales.
- **Why it is attractive:** it is the money Kloud Kart actually kept, which is what Finance
  means by revenue.
- **Why rejected:** pending depends on **when the month was exported**, not on the promotion.
  Orders in the last six days of a month are ~70% pending; orders earlier are never pending.
  A late-month promotion (every Black Friday) would lose most of its orders, while its
  mid-month comparison days keep theirs, so its lift would collapse for a reason that has
  nothing to do with the promotion. Counting at placement treats every day alike: whatever
  share of sales is later cancelled or returned, it is about the same in the window and on the
  comparison days, so it cancels out of the lift ratio. Kept revenue is still shown, so
  Finance's figure is not lost.

### Alternative B: compare with the whole-day average, or with the previous weeks only

- **How it would work:** baseline = average traffic per two hours over ordinary days; or the
  same hours in the four weeks before the promotion only.
- **Why it is attractive:** simpler; "before only" also avoids any after-effect of the sale.
- **Why rejected:** traffic depends strongly on the hour: an 8 pm window against a whole-day
  average overstates the lift of evening sales and understates morning ones. Comparing only
  with earlier weeks ignores 25 months of growth: on a growing store the window beats the past
  partly because it is later, so lift is overstated in Marketing's favour. Four weeks on each
  side cancel a steady trend. The cost, a possible quiet week after a sale (shoppers bought
  early), lowers the baseline slightly; it is noted under "revisit".

### Alternative C: attribute only lines that carry the promotion's code

- **How it would work:** a promotion's orders and revenue are the lines with its promo code.
- **Why it is attractive:** exact and simple; no time window needed for orders.
- **Why rejected:** events carry no promo code, so views and cart adds could not be measured
  the same way as orders, and the window comparison the brief asks for would be impossible.
  It also misses what the sale brings beyond the discounted products. The promo-code lines are
  still visible as a slice of each window.

### Alternative D: one figure, reseller included

- **How it would work:** the reseller is a real customer; include it everywhere.
- **Why it is attractive:** one number per promotion, matching total revenue.
- **Why rejected:** its orders (up to 200 units per line) land inside or outside two-hour
  windows by chance and can dominate a window's revenue, so the lift would partly measure the
  reseller's ordering calendar, not shoppers' response to the sale. Showing both keeps its
  revenue in the totals and out of the lift.

## Consequences

- **What this buys:**
  - Every promotion, early or late in the month, before or after the platform change, is
    measured by the same rules, so lifts are comparable across the whole history.
  - Both departments see their own number: placed demand for Marketing's question ("did the
    sale bring shoppers?") and kept revenue for Finance's ("what did it bring in?").
  - Lift rests on like-for-like hours and weekdays, so it is "visible, not assumed".
- **What this costs:**
  - The headline revenue is higher than money kept by the cancel and return rate. It must be
    labelled clearly, or someone will compare it with Finance's books and call it wrong.
  - More columns per promotion (headline, outcomes, with and without reseller, category slice).
  - Promotions near the start and end of the history, and near the cut-over, have fewer than
    8 comparison days; their baseline is less certain and is flagged.
- **What it costs the client if I am wrong:**
  - If a sale should count only when delivered, late-month promotions are overstated by about
    the share of pending lines later cancelled or returned (≈9% of the pending ≈70%, so roughly
    6% of a late-month window's revenue). Visible in the outcome columns; not hidden.
  - If the baseline is badly chosen, every lift is off in the same direction. Because each
    promotion shows its comparison days, a different rule can be applied without rebuilding
    (the comparison is computed in gold from silver).
- **What would make me revisit this:**
  - Nana or Finance defining a sale differently (◆ items).
  - Evidence that the weeks after a sale are systematically quieter (pull-forward): then the
    baseline uses the weeks before plus a trend adjustment.
  - Another business customer appearing, or the reseller ordering in a pattern linked to sales.
  - A later export updating pending lines for every month (not only November): then pending
    can be resolved instead of labelled.

## What this survives

- **The last-90-days by day and category requirement:** uses the same definitions of time,
  views, orders and revenue; it is another gold table, not a second set of rules.
- **The correction-reason column:** corrections change revenue before these definitions are
  applied; the reason travels with the corrected line (ADR-003).
- **A re-export that resolves pending lines** (as November did): latest export wins (ADR-003),
  outcome columns update, the headline does not move, because the sale was already counted at
  placement.
- **A change of mind about a definition:** each ◆ rule lives in one place in the silver-to-gold
  step; changing it rebuilds gold from silver in minutes, without touching history.
- **Marketing or Finance challenging a promotion's number:** every figure decomposes into its
  window, its comparison days and its outcome columns.

## Dated notes

The decision stands; these notes record how it was implemented once the full history was seen.

- **2026-12-25: the clock period's edges (Time).** On the full history the app clock was one
  hour fast from true midnight 1 March 2025 to true midnight 1 May 2026. At the start the
  recorded hour 1 Mar 2025 00:00–01:00 is empty (the clock jumped forward), so the edge is
  clean. At the end the recorded hour 1 May 2026 00:00–01:00 happened twice: late orders truly
  placed 30 Apr 23:xx and on-time orders truly placed 1 May 00:xx. The recorded time cannot tell
  them apart, so in that hour each app order is judged by its purchase event, the reference
  clock: recorded at least 30 minutes after its purchase click → moved one hour earlier. The
  first full build without this rule left 42 of 1,244,873 app orders an hour late, and the
  build's clock check stopped it from going live; with the rule, 0. Order KK-1027006 (placed
  31 Oct 23:20, recorded 1 Nov 00:20, delivered in the October export) shows the exporter
  itself used true time, which supports the correction.
- **2026-12-25: event prices are stored in whole pesewas (View / cart add / purchase).** The
  definition said "prices in cedis (new platform ÷ 100)". Silver now stores event prices as
  `price_pesewas`, a whole number: the new platform's value as delivered, and the old platform's
  cedis × 100, rounded. One unit across both platforms, as decided, but an integer: exact, and
  the cost breakdown showed the decimal division cost about 1.3 µs per event, roughly 90 s of a
  full build (runtime_report.md). Cedis are shown only where a person reads them, in gold and
  reports (÷ 100). Order-line money (unit price, discount, revenue) stays in decimal cedis,
  because that is where revenue is added up and where Finance's corrections arrive. The column
  was changed by a schema migration (work/tools/migrate_001_event_price.py), not by rebuilding:
  earlier table versions keep their old column and can still be read.
