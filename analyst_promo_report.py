#!/usr/bin/env python3
"""
analyst_promo_report.py -- Kloud Kart's promotion report, as the analyst wrote it.

This is the script the analyst runs on her laptop to answer "did the promotion
work?". It worked on a few months of data. On the two-year history it never
finishes: the laptop runs out of memory and the process is killed.

It is given to you exactly as it is: the baseline you measure against, not a
specification. Its logic was written before the storefront changed platforms,
and nobody has checked it since.

    python analyst_promo_report.py --data ./data --out promo_report.csv

In the lab environment, run it under the laptop's 2 GB limit with:

    docker compose --profile baseline run --rm pandas
"""

import argparse
import glob
import os
import time

import pandas as pd


def load_folder(path):
    files = sorted(glob.glob(os.path.join(path, "**", "*.parquet"), recursive=True))
    print(f"reading {len(files):,} files from {path}", flush=True)
    frames = [pd.read_parquet(f) for f in files]
    return pd.concat(frames, ignore_index=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", default="./data")
    ap.add_argument("--out", default="promo_report.csv")
    args = ap.parse_args()
    t0 = time.time()

    products = pd.read_parquet(os.path.join(args.data, "reference", "products.parquet"))
    promos = pd.read_csv(os.path.join(args.data, "reference", "promotions.csv"),
                         parse_dates=["starts_at_local", "ends_at_local"])

    events = load_folder(os.path.join(args.data, "clickstream"))
    events["event_ts"] = pd.to_datetime(events["event_ts"], utc=True).dt.tz_localize(None)
    events = events.merge(products[["product_id", "category"]], on="product_id", how="left")

    orders = load_folder(os.path.join(args.data, "orders"))
    orders["order_ts"] = pd.to_datetime(orders["order_ts"])
    orders["revenue"] = (orders["quantity"] * orders["unit_price_ghs"].astype(float)
                         - orders["discount_ghs"].astype(float))
    orders = orders.merge(products[["product_id", "category"]], on="product_id", how="left")
    print(f"loaded {len(events):,} events and {len(orders):,} order lines "
          f"in {time.time() - t0:,.0f}s", flush=True)

    rows = []
    for p in promos.itertuples():
        in_win = (events["event_ts"] >= p.starts_at_local) & (events["event_ts"] < p.ends_at_local)
        ev = events[in_win]
        if p.category != "ALL":
            ev = ev[ev["category"] == p.category]
        o_win = (orders["order_ts"] >= p.starts_at_local) & (orders["order_ts"] < p.ends_at_local)
        od = orders[o_win & (orders["status"] != "cancelled")]
        if p.category != "ALL":
            od = od[od["category"] == p.category]
        views = int((ev["event_type"] == "page_view").sum())
        carts = int((ev["event_type"] == "cart_add").sum())
        buys = int((ev["event_type"] == "purchase").sum())
        rows.append({
            "promo_code": p.promo_code, "category": p.category,
            "starts_at": p.starts_at_local, "views": views, "cart_adds": carts,
            "purchases": buys, "orders": od["order_id"].nunique(),
            "revenue_ghs": round(od["revenue"].sum(), 2),
            "view_to_buy": round(buys / views, 4) if views else None,
        })
    pd.DataFrame(rows).to_csv(args.out, index=False)
    print(f"wrote {len(rows)} promotions to {args.out} in {time.time() - t0:,.0f}s")


if __name__ == "__main__":
    main()
