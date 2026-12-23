#!/usr/bin/env python3
"""
generate_history.py -- Kloud Kart's two-year history export.

This rebuilds, on your machine, what the platform team handed over: two years
of storefront clickstream and order exports, exactly as the old and new systems
wrote them to the shared drive. Nobody tidied it up before it was exported.

Run as shipped. You will be told which cohort to run under.

--------------------------------------------------------------------------------
USAGE
--------------------------------------------------------------------------------
    # the full history (a few GB of Parquet; allow 15-40 minutes)
    python generate_history.py --cohort <your-cohort> --out ./data

    # a small copy while you develop (about 1/50th of the volume)
    python generate_history.py --cohort <your-cohort> --out ./data-dev --scale 0.02

The output folder must be empty or not exist yet. Re-running with the same
cohort and scale gives the same bytes of data, row for row.

--------------------------------------------------------------------------------
WHAT IT WRITES
--------------------------------------------------------------------------------
    <out>/
      clickstream/            storefront events (views, searches, carts,
                              wishlists, purchases), as exported
      orders/                 monthly order-line exports from the order system
      reference/products.parquet
      reference/promotions.csv    marketing's promotion calendar
      corrections/finance_corrections.csv
                              Finance's list of order lines to correct

Memory use stays well under 1 GB at any scale: the generator works one day at
a time and writes files as it goes.
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import hashlib
import json
import sys
import time
from decimal import Decimal
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

VERSION = "2026.09"

# --------------------------------------------------------------------- calendar
START = dt.date(2024, 10, 1)
END = dt.date(2026, 9, 30)                      # inclusive, 730 days
PLATFORM_LIVE = dt.date(2025, 7, 14)            # new storefront platform
DARK_DAYS = {dt.date(2025, 7, 12), dt.date(2025, 7, 13)}   # cut-over weekend
MICROBATCH_UNTIL = dt.date(2025, 10, 13)        # early platform exporter
GATEWAY_FROM = dt.date(2025, 3, 1)
GATEWAY_UNTIL = dt.date(2026, 4, 30)
RESENT_DAYS = [dt.date(2026, 2, 10), dt.date(2026, 2, 11), dt.date(2026, 2, 12)]
RESENT_INTO = dt.date(2026, 2, 16)
REEXPORT_MONTH = (2025, 11)
REEXPORT_ON = dt.date(2026, 1, 5)
PLATFORM_EXPORTS_FROM = dt.date(2025, 8, 2)     # order exports on/after this date

EPOCH = dt.date(1970, 1, 1)
DAY_S = 86_400
FLUSH_ROWS = 1_500_000

# ------------------------------------------------------------------- catalogue
CATEGORIES = {
    "Phones and Accessories": {
        "brands": ["Tecno", "Infinix", "itel", "Samsung", "Oraimo", "Xiaomi", "Nokia"],
        "subs": {"Smartphones": (650, 4800), "Feature Phones": (90, 350),
                 "Power Banks": (80, 450), "Chargers and Cables": (18, 160),
                 "Cases and Protectors": (15, 120), "Earphones": (35, 900)},
    },
    "Appliances": {
        "brands": ["Nasco", "Midea", "Binatone", "Hisense", "Bruhm", "LG", "Polystar"],
        "subs": {"Blenders": (180, 900), "Fans": (220, 950), "Kettles": (120, 420),
                 "Freezers": (2600, 7800), "Microwaves": (750, 2400),
                 "Washing Machines": (2900, 9500), "Irons": (95, 380)},
    },
    "Fashion": {
        "brands": ["Kente Couture", "Ankara House", "Accra Threads", "Osu Street",
                   "Kumasi Leather", "Volta Denim"],
        "subs": {"Dresses": (120, 650), "Shirts": (70, 320), "Sandals": (60, 280),
                 "Sneakers": (150, 780), "Bags": (90, 600), "Accessories": (25, 180)},
    },
    "Groceries": {
        "brands": ["Frytol", "Royal Aroma", "Voltic", "Fanmilk", "Milo", "Gino",
                   "Ideal", "Tasty Tom"],
        "subs": {"Cooking Oil": (35, 260), "Rice": (60, 420), "Beverages": (4, 90),
                 "Dairy": (6, 85), "Canned Goods": (8, 70), "Snacks": (3, 45)},
    },
}
N_PRODUCTS = 1200
N_CUSTOMERS = 300_000
RESELLER_ID = 100_001

CITIES = ["Accra", "Kumasi", "Tema", "Takoradi", "Tamale", "Cape Coast", "Ho",
          "Sunyani", "Koforidua", "Lagos"]
CITY_W = [0.38, 0.17, 0.10, 0.07, 0.06, 0.05, 0.04, 0.04, 0.04, 0.05]
REFERRERS = ["direct", "google", "facebook", "instagram", "whatsapp", "email", "tiktok"]
REF_W = [0.34, 0.24, 0.12, 0.09, 0.12, 0.04, 0.05]
DEVICES = ["android", "ios", "desktop", "mobile_web"]
APP_VERSIONS = ["5.0.2", "5.1.0", "5.2.1", "5.3.0", "5.4.4"]

HOUR_W = np.array([1.0, 0.6, 0.4, 0.3, 0.3, 0.5, 1.0, 1.8, 2.6, 3.2, 3.6, 3.9,
                   4.3, 4.2, 3.8, 3.6, 3.7, 4.0, 4.6, 5.2, 5.5, 4.9, 3.6, 2.0])
HOUR_W = HOUR_W / HOUR_W.sum()
WEEKDAY_F = [0.97, 0.96, 0.98, 1.00, 1.10, 1.16, 0.88]   # Mon..Sun

# legacy vs platform vocabularies
LEGACY_TYPES = np.array(["page_view", "search", "cart_add", "wishlist", "purchase"])
PLATFORM_TYPES = np.array(["view", "search", "add_to_cart", "wishlist", "purchase"])
T_VIEW, T_SEARCH, T_CART, T_WISH, T_BUY = range(5)

STATUSES = np.array(["delivered", "cancelled", "returned", "pending"])


def labels(idx, values) -> pa.Array:
    """Map small integer codes to strings without a Python loop."""
    return pc.take(pa.array(list(values), pa.string()), pa.array(np.asarray(idx, np.int32)))


def seed_for(cohort: str) -> int:
    h = hashlib.sha256(f"kloudkart-history::{cohort}".encode()).digest()
    return int.from_bytes(h[:8], "little")


def epoch_s(d: dt.date) -> int:
    return (d - EPOCH).days * DAY_S


def month_key(d: dt.date) -> tuple[int, int]:
    return (d.year, d.month)


# ------------------------------------------------------------------ the world
class World:
    def __init__(self, cohort: str, scale: float):
        self.cohort = cohort
        self.scale = scale
        self.seed = seed_for(cohort)
        rng = np.random.default_rng([self.seed, 0])
        self._catalogue(rng)
        self._customers(rng)
        self._promotions(rng)

    # products ------------------------------------------------------------
    def _catalogue(self, rng):
        rows = []
        pid = 10_000
        cat_names = list(CATEGORIES)
        cat_share = [0.34, 0.18, 0.24, 0.24]
        counts = (np.array(cat_share) * N_PRODUCTS).astype(int)
        counts[-1] = N_PRODUCTS - counts[:-1].sum()
        for cat, n in zip(cat_names, counts):
            spec = CATEGORIES[cat]
            subs = list(spec["subs"])
            for i in range(n):
                pid += 1
                sub = subs[i % len(subs)]
                lo, hi = spec["subs"][sub]
                brand = spec["brands"][int(rng.integers(len(spec["brands"])))]
                price = float(np.exp(rng.uniform(np.log(lo), np.log(hi))))
                price = round(price, 0) - 0.01 if price > 20 else round(price, 1)
                launched = START - dt.timedelta(days=int(rng.integers(30, 900)))
                if rng.random() < 0.12:        # some products launch mid-history
                    launched = START + dt.timedelta(days=int(rng.integers(0, 600)))
                rows.append((pid, f"{brand} {sub[:-1] if sub.endswith('s') else sub} "
                                  f"{chr(65 + i % 26)}{10 + i}", cat, sub, brand,
                             round(price, 2), launched))
        self.products = rows
        self.pid = np.array([r[0] for r in rows], dtype=np.int32)
        self.pcat = np.array([cat_names.index(r[2]) for r in rows], dtype=np.int8)
        self.pprice = np.array([r[5] for r in rows], dtype=np.float64)
        self.plaunch = np.array([(r[6] - EPOCH).days for r in rows], dtype=np.int32)
        self.cat_names = cat_names

        # popularity: long tail, one runaway best-seller (a smartphone)
        rank = rng.permutation(N_PRODUCTS) + 1
        w = 1.0 / rank ** 1.05
        phones = np.where((self.pcat == 0) & (self.pprice > 600))[0]
        self.star = int(phones[int(rng.integers(len(phones)))])
        w[self.star] = w.sum() * 0.09
        self.pop = w / w.sum()
        self.cat_idx = [np.where(self.pcat == c)[0] for c in range(len(cat_names))]

    def product_table(self) -> pa.Table:
        r = self.products
        return pa.table({
            "product_id": pa.array([x[0] for x in r], pa.int32()),
            "product_name": [x[1] for x in r],
            "category": [x[2] for x in r],
            "subcategory": [x[3] for x in r],
            "brand": [x[4] for x in r],
            "list_price_ghs": pa.array([Decimal(f"{x[5]:.2f}") for x in r],
                                       pa.decimal128(12, 2)),
            "launched_on": pa.array([x[6] for x in r], pa.date32()),
        })

    # customers -----------------------------------------------------------
    def _customers(self, rng):
        rank = rng.permutation(N_CUSTOMERS) + 1
        w = 1.0 / rank ** 0.55
        w = w / w.sum()
        self.cust_p = w
        self.cust_city = rng.choice(len(CITIES), N_CUSTOMERS, p=CITY_W).astype(np.int8)

    # promotions ----------------------------------------------------------
    def _promotions(self, rng):
        promos = []
        d = START
        while d <= END:
            y, m = d.year, d.month
            nxt = dt.date(y + (m == 12), m % 12 + 1, 1)
            days = [x for x in range((nxt - d).days)
                    if d + dt.timedelta(days=x) not in DARK_DAYS]
            picks = sorted(rng.choice(days, 3, replace=False))
            for k, off in enumerate(picks):
                day = d + dt.timedelta(days=int(off))
                if day > END:
                    continue
                cat = int(rng.integers(len(self.cat_names)))
                cands = self.cat_idx[cat]
                top = cands[np.argsort(-self.pop[cands])[:25]]
                hero = int(top[int(rng.integers(len(top)))])
                start_h = int(rng.choice([10, 12, 18, 19, 20, 21]))
                start = dt.datetime.combine(day, dt.time(start_h))
                promos.append({
                    "promo_code": f"FS{y % 100:02d}{m:02d}{'ABC'[k]}",
                    "promo_name": f"Flash sale: {self.cat_names[cat]}",
                    "category": self.cat_names[cat], "cat": cat,
                    "hero": hero, "discount_pct": int(rng.choice([10, 15, 20, 25, 30, 40])),
                    "start": start, "end": start + dt.timedelta(hours=2), "kind": "flash",
                })
            d = nxt
        for bf in (dt.date(2024, 11, 29), dt.date(2025, 11, 28)):
            promos.append({
                "promo_code": f"BLACKFRI{bf.year % 100}", "promo_name": "Black Friday",
                "category": "ALL", "cat": -1, "hero": self.star, "discount_pct": 20,
                "start": dt.datetime.combine(bf, dt.time(0)),
                "end": dt.datetime.combine(bf + dt.timedelta(days=1), dt.time(0)),
                "kind": "day",
            })
        promos.sort(key=lambda p: p["start"])
        self.promos = promos
        # the promotion whose app discounts were never recorded (Finance found it)
        self.mis_recorded = next(p for p in promos
                                 if p["kind"] == "flash" and p["start"].date() >= dt.date(2026, 3, 1))

    def promos_on(self, day: dt.date):
        return [p for p in self.promos
                if p["start"].date() <= day < (p["end"] - dt.timedelta(seconds=1)).date()
                + dt.timedelta(days=1)]

    # volume --------------------------------------------------------------
    def base_orders(self, day: dt.date) -> float:
        t = (day - START).days / (END - START).days
        v = 2600 + 2000 * t
        v *= WEEKDAY_F[day.weekday()]
        if day.month == 12 and day.day <= 24:
            v *= 1.6
        if day.month == 1 and day.day <= 10:
            v *= 0.8
        return v * self.scale


# -------------------------------------------------------------- partition sink
class Sink:
    """Buffers rows per output partition and writes Parquet files."""

    def __init__(self, root: Path):
        self.root = root
        self.buf: dict[str, list[pa.Table]] = {}
        self.rows: dict[str, int] = {}
        self.part_no: dict[str, int] = {}
        self.files = 0
        self.bytes = 0

    def add(self, key: str, table: pa.Table, **write_opts):
        if table.num_rows == 0:
            return
        self.buf.setdefault(key, []).append(table)
        self.rows[key] = self.rows.get(key, 0) + table.num_rows
        self._opts = getattr(self, "_opts", {})
        self._opts[key] = write_opts
        if self.rows[key] >= FLUSH_ROWS:
            self.flush(key)

    def _write(self, key: str, table: pa.Table, name: str, compression: str):
        d = self.root / key
        d.mkdir(parents=True, exist_ok=True)
        p = d / name
        pq.write_table(table, p, compression=compression)
        self.files += 1
        self.bytes += p.stat().st_size

    def flush(self, key: str, pieces: int = 1, prefix: str = "part"):
        if key not in self.buf:
            return
        opts = self._opts.get(key, {})
        table = pa.concat_tables(self.buf.pop(key))
        self.rows.pop(key, None)
        comp = opts.get("compression", "snappy")
        order = opts.get("sort_by")
        if order:
            table = table.sort_by(order)
        if pieces <= 1:
            n = self.part_no.get(key, 0)
            self.part_no[key] = n + 1
            self._write(key, table, f"{prefix}-{n:05d}.parquet", comp)
            return
        bounds = np.linspace(0, table.num_rows, pieces + 1).astype(int)
        for i in range(pieces):
            n = self.part_no.get(key, 0)
            self.part_no[key] = n + 1
            chunk = table.slice(bounds[i], bounds[i + 1] - bounds[i])
            if chunk.num_rows:
                self._write(key, chunk, f"{prefix}-{n:05d}.parquet", comp)

    def keys(self):
        return list(self.buf)


# ----------------------------------------------------------------- generation
class Generator:
    def __init__(self, world: World, out: Path):
        self.w = world
        self.out = out
        self.click = Sink(out / "clickstream")
        self.orders = Sink(out / "orders")
        self.order_month: list[pa.Table] = []
        self.reexport_keep: list[pa.Table] = []
        self.resent: list[pa.Table] = []
        self.corrections: list[tuple] = []
        self.order_seq = 0
        self.session_seq = 0
        self.event_seq = 0
        self.truth = {"orders": 0, "order_lines": 0, "events": 0,
                      "events_resent_duplicates": 0, "order_lines_reexported": 0,
                      "gateway_shifted_lines": 0, "anonymous_events": 0,
                      "star_product_id": int(world.pid[world.star]),
                      "star_product_events": 0, "reseller_lines": 0,
                      "free_gift_lines": 0, "mis_recorded_promo":
                      world.mis_recorded["promo_code"], "microbatch_files": 0}

    # ---- one day of orders -------------------------------------------------
    def _orders_for_day(self, rng, day: dt.date):
        w = self.w
        promos = w.promos_on(day)
        base = w.base_orders(day)
        n = int(rng.poisson(base))
        secs = (rng.choice(24, n, p=HOUR_W) * 3600 + rng.integers(0, 3600, n)).astype(np.int64)
        promo_of = np.full(n, -1, dtype=np.int32)
        extra_secs, extra_promo = [], []
        for p in promos:
            ps = max(0, int((p["start"] - dt.datetime.combine(day, dt.time())).total_seconds()))
            pe = min(DAY_S, int((p["end"] - dt.datetime.combine(day, dt.time())).total_seconds()))
            if pe <= ps:
                continue
            k = int(rng.poisson(base * (0.6 if p["kind"] == "flash" else 1.4)))
            extra_secs.append(rng.integers(ps, pe, k))
            extra_promo.append(np.full(k, w.promos.index(p), dtype=np.int32))
            inside = (secs >= ps) & (secs < pe)
            promo_of[inside] = w.promos.index(p)
        if extra_secs:
            secs = np.concatenate([secs] + extra_secs)
            promo_of = np.concatenate([promo_of] + extra_promo)
        n = len(secs)
        if n == 0:
            return None
        order_no = self.order_seq + np.arange(n, dtype=np.int64)
        self.order_seq += n

        cust = rng.choice(N_CUSTOMERS, n, p=w.cust_p).astype(np.int64) + 1
        reseller = rng.random(n) < 0.004
        cust[reseller] = RESELLER_ID
        channel = rng.choice(3, n, p=[0.47, 0.43, 0.10])       # web, app, whatsapp
        city = w.cust_city[cust - 1]

        n_lines = 1 + rng.poisson(0.75, n)
        n_lines[reseller] = 1 + rng.poisson(2.0, reseller.sum())
        L = int(n_lines.sum())
        oi = np.repeat(np.arange(n), n_lines)
        line_no = (np.arange(L) - np.repeat(np.cumsum(n_lines) - n_lines, n_lines) + 1)

        # products: promo orders lean on the promo's category and hero product
        prod = rng.choice(N_PRODUCTS, L, p=w.pop)
        lp = promo_of[oi]
        for pi in np.unique(lp[lp >= 0]):
            p = w.promos[pi]
            m = np.where(lp == pi)[0]
            if p["cat"] >= 0:
                cands = w.cat_idx[p["cat"]]
                cp = w.pop[cands] / w.pop[cands].sum()
                prod[m] = cands[rng.choice(len(cands), len(m), p=cp)]
            hero = rng.random(len(m)) < 0.45
            prod[m[hero]] = p["hero"]
        # products not launched yet are swapped for the best-seller
        unl = w.plaunch[prod] > (day - EPOCH).days
        prod[unl] = w.star

        qty = 1 + rng.geometric(0.72, L) - 1
        rl = reseller[oi]
        qty[rl] = rng.integers(20, 201, rl.sum())
        price = w.pprice[prod].copy()
        disc = np.zeros(L)
        promo_code = np.full(L, None, dtype=object)
        for pi in np.unique(lp[lp >= 0]):
            p = w.promos[pi]
            m = np.where((lp == pi) & ((w.pcat[prod] == p["cat"]) | (p["cat"] < 0)))[0]
            used = m[rng.random(len(m)) < 0.85]
            disc[used] = np.round(price[used] * qty[used] * p["discount_pct"] / 100, 2)
            promo_code[used] = p["promo_code"]

        # free gifts on some flash-sale orders: an extra zero-priced line
        gift_orders = np.where((promo_of >= 0) & (rng.random(n) < 0.05))[0]
        if len(gift_orders):
            g = len(gift_orders)
            oi = np.concatenate([oi, gift_orders])
            line_no = np.concatenate([line_no, n_lines[gift_orders] + 1])
            groc = w.cat_idx[3]
            prod = np.concatenate([prod, groc[rng.integers(0, len(groc), g)]])
            qty = np.concatenate([qty, np.ones(g, dtype=qty.dtype)])
            price = np.concatenate([price, np.zeros(g)])
            disc = np.concatenate([disc, np.zeros(g)])
            promo_code = np.concatenate([promo_code, np.full(g, "FREEGIFT", dtype=object)])
            self.truth["free_gift_lines"] += g
            order = np.lexsort((line_no, oi))
            oi, line_no, prod, qty, price, disc, promo_code = (
                a[order] for a in (oi, line_no, prod, qty, price, disc, promo_code))
        L = len(oi)

        # final status of each order
        status = rng.choice(3, n, p=[0.905, 0.06, 0.035])
        true_ts = epoch_s(day) + secs
        return {
            "n": n, "L": L, "order_no": order_no, "cust": cust, "channel": channel,
            "city": city, "true_ts": true_ts, "status": status, "promo_of": promo_of,
            "oi": oi, "line_no": line_no, "prod": prod, "qty": qty, "price": price,
            "disc": disc, "promo_code": promo_code, "reseller": reseller,
        }

    # ---- one day of clickstream -------------------------------------------
    def _events_for_day(self, rng, day: dt.date, o):
        w = self.w
        cols = {k: [] for k in ("session", "cust", "prod", "etype", "ts", "price",
                                "device", "city", "order", "ref")}

        def emit(session, cust, prod, etype, ts, price, device, city, order, ref):
            for k, v in zip(cols, (session, cust, prod, etype, ts, price, device, city,
                                   order, ref)):
                cols[k].append(v)

        # order-linked sessions: views, cart adds and one purchase per line
        if o is not None:
            n, L = o["n"], o["L"]
            sess = self.session_seq + np.arange(n)
            self.session_seq += n
            dev_of_channel = np.where(o["channel"] == 1,
                                      rng.choice([0, 1], n, p=[0.78, 0.22]),
                                      np.where(o["channel"] == 0,
                                               rng.choice([2, 3], n, p=[0.4, 0.6]), 3))
            ref = rng.choice(len(REFERRERS), n, p=REF_W)
            oi = o["oi"]
            buy_ts = o["true_ts"][oi] - rng.integers(5, 60, L)
            cart_ts = buy_ts - rng.integers(60, 1200, L)
            nv = 1 + rng.poisson(1.6, L)
            vi = np.repeat(np.arange(L), nv)
            view_ts = np.repeat(cart_ts, nv) - rng.integers(20, 1800, len(vi))
            shown = o["price"][:L].copy()
            # the storefront shows the promo price during a promo
            pp = o["promo_of"][oi]
            for pi in np.unique(pp[pp >= 0]):
                p = w.promos[pi]
                m = (pp == pi) & ((w.pcat[o["prod"]] == p["cat"]) | (p["cat"] < 0))
                shown[m] = np.round(o["price"][m] * (1 - p["discount_pct"] / 100), 2)
            order_id = np.array([None] * L, dtype=object)
            for block, etype, ts, idx in (
                    ("v", T_VIEW, view_ts, vi),
                    ("c", T_CART, cart_ts, np.arange(L)),
                    ("b", T_BUY, buy_ts, np.arange(L))):
                li = idx
                emit(sess[oi[li]], o["cust"][oi[li]], o["prod"][li], np.full(len(li), etype),
                     ts, shown[li], dev_of_channel[oi[li]], o["city"][oi[li]],
                     o["order_no"][oi[li]] if etype == T_BUY else np.full(len(li), -1),
                     ref[oi[li]])

        # browsing sessions that did not buy
        base = w.base_orders(day) * 3.2
        promos = w.promos_on(day)
        n_s = int(rng.poisson(base))
        s_start = (rng.choice(24, n_s, p=HOUR_W) * 3600 + rng.integers(0, 3600, n_s))
        s_promo = np.full(n_s, -1)
        extra, extra_p = [], []
        for p in promos:
            ps = max(0, int((p["start"] - dt.datetime.combine(day, dt.time())).total_seconds()))
            pe = min(DAY_S, int((p["end"] - dt.datetime.combine(day, dt.time())).total_seconds()))
            if pe <= ps:
                continue
            k = int(rng.poisson(base * (0.7 if p["kind"] == "flash" else 1.5)))
            extra.append(rng.integers(ps, pe, k))
            extra_p.append(np.full(k, w.promos.index(p)))
            s_promo[(s_start >= ps) & (s_start < pe)] = w.promos.index(p)
        if extra:
            s_start = np.concatenate([s_start] + extra)
            s_promo = np.concatenate([s_promo] + extra_p)
        n_s = len(s_start)
        if n_s:
            sess = self.session_seq + np.arange(n_s)
            self.session_seq += n_s
            anon = rng.random(n_s) < 0.40
            cust = rng.choice(N_CUSTOMERS, n_s, p=w.cust_p).astype(np.int64) + 1
            cust[anon] = -1
            city = np.where(anon, rng.choice(len(CITIES), n_s, p=CITY_W),
                            w.cust_city[np.maximum(cust, 1) - 1])
            device = rng.choice(4, n_s, p=[0.46, 0.12, 0.17, 0.25])
            ref = rng.choice(len(REFERRERS), n_s, p=REF_W)
            ne = rng.geometric(1 / 9.0, n_s)
            si = np.repeat(np.arange(n_s), ne)
            E = len(si)
            gaps = rng.exponential(40.0, E).astype(np.int64)
            first = np.repeat(np.cumsum(ne) - ne, ne)
            cg = np.cumsum(gaps)
            offs = cg - cg[first]
            ts = epoch_s(day) + s_start[si] + offs
            etype = rng.choice([T_VIEW, T_SEARCH, T_CART, T_WISH], E,
                               p=[0.80, 0.08, 0.07, 0.05])
            prod = rng.choice(N_PRODUCTS, E, p=w.pop)
            sp = s_promo[si]
            for pi in np.unique(sp[sp >= 0]):
                p = w.promos[pi]
                m = np.where(sp == pi)[0]
                if p["cat"] >= 0:
                    cands = w.cat_idx[p["cat"]]
                    cp = w.pop[cands] / w.pop[cands].sum()
                    take = m[rng.random(len(m)) < 0.7]
                    prod[take] = cands[rng.choice(len(cands), len(take), p=cp)]
                hero = m[rng.random(len(m)) < 0.55]
                prod[hero] = p["hero"]
            unl = w.plaunch[prod] > (day - EPOCH).days
            prod[unl] = w.star
            price = w.pprice[prod].copy()
            for pi in np.unique(sp[sp >= 0]):
                p = w.promos[pi]
                m = (sp == pi) & ((w.pcat[prod] == p["cat"]) | (p["cat"] < 0))
                price[m] = np.round(price[m] * (1 - p["discount_pct"] / 100), 2)
            prod = prod.astype(np.int64)
            prod[etype == T_SEARCH] = -1
            price[etype == T_SEARCH] = np.nan
            emit(sess[si], cust[si], prod, etype, ts, price, device[si], city[si],
                 np.full(E, -1), ref[si])

        cat = {k: np.concatenate(v) if v else np.array([]) for k, v in cols.items()}
        return cat

    def _event_table(self, rng, ev, platform: bool):
        w = self.w
        E = len(ev["ts"])
        eid = self.event_seq + rng.permutation(E).astype(np.int64)
        self.event_seq += E
        order = np.argsort(ev["ts"], kind="stable")
        ev = {k: v[order] for k, v in ev.items()}
        eid = eid[order]

        prod_idx = ev["prod"].astype(np.int64)
        has_prod = prod_idx >= 0
        pid = np.where(has_prod, w.pid[np.maximum(prod_idx, 0)], 0)
        pid_arr = pa.array(pid.astype(np.int32), mask=~has_prod)
        cust = ev["cust"].astype(np.int64)
        anon = cust < 0
        self.truth["anonymous_events"] += int(anon.sum())
        self.truth["star_product_events"] += int((prod_idx == w.star).sum())
        is_buy = ev["order"] >= 0
        oid = pc.binary_join_element_wise(
            "KK-", pc.cast(pa.array(ev["order"].astype(np.int64) + 1_000_000), pa.string()), "")
        oid = pc.if_else(pa.array(is_buy), oid, pa.nulls(E, pa.string()))
        types = PLATFORM_TYPES if platform else LEGACY_TYPES
        ts = pa.array(ev["ts"].astype(np.int64) * 1_000_000,
                      pa.timestamp("us", tz="UTC") if platform else pa.timestamp("us"))
        cols = {
            "event_id": pc.binary_join_element_wise(
                "ev" if platform else "E", pc.cast(pa.array(eid), pa.string()), ""),
            "session_id": pc.binary_join_element_wise(
                "s-" if platform else "S", pc.cast(pa.array(
                    ev["session"].astype(np.int64) + 5_000_000), pa.string()), ""),
            "customer_id": (pa.array(np.where(anon, 0, cust)) if platform
                            else pa.array(cust, mask=anon)),
            "product_id": pid_arr,
            "event_type": labels(ev["etype"], types),
            "event_ts": ts,
        }
        price = ev["price"].astype(np.float64)
        nan = np.isnan(price)
        if platform:
            cols["price_pesewas"] = pa.array(np.round(np.nan_to_num(price) * 100)
                                             .astype(np.int64), mask=nan)
        else:
            cols["price_ghs"] = pa.array(price, mask=nan)
        cols["device"] = labels(ev["device"], DEVICES)
        cols["city"] = labels(ev["city"], CITIES)
        cols["referrer"] = labels(ev["ref"], REFERRERS)
        cols["order_id"] = oid
        if platform:
            av = rng.choice(len(APP_VERSIONS), E, p=[0.05, 0.1, 0.25, 0.3, 0.3])
            app = np.isin(ev["device"].astype(int), [0, 1])
            cols["app_version"] = pc.if_else(pa.array(app), labels(av, APP_VERSIONS),
                                             pa.nulls(E, pa.string()))
        t = pa.table(cols)

        # arrival: most events land within hours; a few take days
        delay = rng.exponential(2.0 * 3600, E)
        slow = rng.random(E) < 0.03
        delay[slow] += rng.uniform(12 * 3600, 60 * 3600, slow.sum())
        arrival = ev["ts"] + delay.astype(np.int64)
        return t, arrival

    # ---- orders table ------------------------------------------------------
    def _order_table(self, o, export_date: dt.date, day: dt.date, final: bool):
        w = self.w
        oi = o["oi"]
        L = len(oi)
        platform = export_date >= PLATFORM_EXPORTS_FROM
        rec_ts = o["true_ts"][oi].copy()
        gw = (o["channel"][oi] == 1) & (GATEWAY_FROM <= day <= GATEWAY_UNTIL)
        rec_ts[gw] += 3600
        if not final:
            self.truth["gateway_shifted_lines"] += int(gw.sum())
        status = o["status"][oi].copy()
        if not final:
            days_before = (export_date - day).days
            if days_before <= 6:
                pend = np.random.default_rng([w.seed, 7, (day - EPOCH).days]).random(L) < 0.7
                status[pend] = 3
        disc = o["disc"].copy()
        mr = w.mis_recorded
        mr_i = w.promos.index(mr)
        miss = (o["promo_of"][oi] == mr_i) & (o["channel"][oi] == 1) & (disc > 0)
        if miss.any() and not final:
            for j in np.where(miss)[0]:
                self.corrections.append((int(o["order_no"][oi[j]]), int(o["line_no"][j]),
                                         round(float(disc[j]), 2)))
        disc[miss] = 0.0
        cust = o["cust"][oi]
        cust_col = (pa.array(np.char.add("C", np.char.zfill(cust.astype(str), 7)))
                    if platform else pa.array(cust))
        exp_ts = dt.datetime.combine(export_date, dt.time(2, 15))
        oid = pc.binary_join_element_wise(
            "KK-", pc.cast(pa.array(o["order_no"][oi] + 1_000_000), pa.string()), "")
        return pa.table({
            "order_id": oid,
            "line_no": pa.array(o["line_no"].astype(np.int32)),
            "customer_id": cust_col,
            "product_id": pa.array(w.pid[o["prod"]]),
            "quantity": pa.array(o["qty"].astype(np.int32)),
            "unit_price_ghs": pa.array([Decimal(f"{x:.2f}") for x in o["price"]],
                                       pa.decimal128(12, 2)),
            "discount_ghs": pa.array([Decimal(f"{x:.2f}") for x in disc],
                                     pa.decimal128(12, 2)),
            "promo_code": pa.array(o["promo_code"].tolist(), pa.string()),
            "order_ts": pa.array(rec_ts * 1_000_000, pa.timestamp("us")),
            "channel": pa.array(np.array(["web", "app", "whatsapp"])[o["channel"][oi]]),
            "city": pa.array(np.array(CITIES)[o["city"][oi]]),
            "status": pa.array(STATUSES[status]),
            "exported_at": pa.array([exp_ts] * L, pa.timestamp("us")),
        })

    # ---- the main loop -----------------------------------------------------
    def run(self, progress=True):
        w = self.w
        day = START
        t0 = time.time()
        month_orders: list = []
        while day <= END:
            rng = np.random.default_rng([w.seed, 1, (day - EPOCH).days])
            platform = day >= PLATFORM_LIVE
            if day not in DARK_DAYS:
                o = self._orders_for_day(rng, day)
                ev = self._events_for_day(rng, day, o)
                table, arrival = self._event_table(rng, ev, platform)
                self.truth["events"] += table.num_rows
                if o is not None:
                    self.truth["orders"] += o["n"]
                    self.truth["order_lines"] += o["L"]
                    self.truth["reseller_lines"] += int(o["reseller"][o["oi"]].sum())
                    month_orders.append((day, o))
                self._route_events(table, arrival, platform)
                if day in RESENT_DAYS:
                    self.resent.append(table)
            self._close_click_partitions(day)

            nxt = day + dt.timedelta(days=1)
            if nxt.month != day.month or nxt > END:
                self._export_orders(day, month_orders)
                month_orders = []
            if progress and (day.day == 1 or nxt > END):
                el = time.time() - t0
                print(f"  {day.isoformat()}  events so far {self.truth['events']:>12,}  "
                      f"files {self.click.files + self.orders.files:>6,}  {el:6.0f}s",
                      file=sys.stderr, flush=True)
            day = nxt
        for k in self.click.keys():
            self._flush_click(k)
        for k in self.orders.keys():
            self.orders.flush(k)

    def _route_events(self, table: pa.Table, arrival: np.ndarray, platform: bool):
        ad = (arrival // DAY_S).astype(np.int64)
        if platform:
            keys = ad
        else:
            # legacy exporter: one folder per calendar month of arrival
            dates = ad.astype("datetime64[D]")
            keys = dates.astype("datetime64[M]").astype(np.int64)
        order = np.argsort(arrival, kind="stable")
        table = table.take(pa.array(order))
        keys = keys[order]
        uniq, starts = np.unique(keys, return_index=True)
        ends = list(starts[1:]) + [len(keys)]
        for k, s, e in zip(uniq, starts, ends):
            chunk = table.slice(int(s), int(e - s))
            if platform:
                d = EPOCH + dt.timedelta(days=int(k))
                key = f"ingest_date={d.isoformat()}"
                self.click.add(key, chunk, compression="zstd")
            else:
                y, m = divmod(int(k), 12)
                key = f"year={1970 + y}/month={m + 1:02d}"
                self.click.add(key, chunk, compression="snappy")

    def _flush_click(self, key: str):
        if key.startswith("ingest_date="):
            d = dt.date.fromisoformat(key.split("=")[1])
            if d <= MICROBATCH_UNTIL:
                before = self.click.files
                self.click.flush(key, pieces=96, prefix="mb")
                self.truth["microbatch_files"] += self.click.files - before
                return
            if d == RESENT_INTO and self.resent:
                # the platform re-sent three earlier days; they land as an extra file
                self.click.flush(key)
                dup = pa.concat_tables(self.resent)
                self.truth["events_resent_duplicates"] += dup.num_rows
                n = self.click.part_no.get(key, 0)
                self.click.part_no[key] = n + 1
                self.click._write(key, dup, f"part-{n:05d}-resend.parquet", "zstd")
                self.resent = []
                return
        self.click.flush(key)

    def _close_click_partitions(self, day: dt.date):
        today = (day - EPOCH).days
        for k in self.click.keys():
            if k.startswith("ingest_date="):
                d = dt.date.fromisoformat(k.split("=")[1])
                if (d - EPOCH).days < today:
                    self._flush_click(k)
            else:
                y = int(k[5:9])
                m = int(k.split("month=")[1])
                if (y, m) < month_key(day) or day >= PLATFORM_LIVE:
                    self._flush_click(k)

    def _export_orders(self, last_day: dt.date, month_orders):
        if not month_orders:
            return
        y, m = last_day.year, last_day.month
        export_date = dt.date(y + (m == 12), m % 12 + 1, 2)
        key = f"export_date={export_date.isoformat()}"
        for day, o in month_orders:
            self.orders.add(key, self._order_table(o, export_date, day, final=False),
                            compression="snappy")
            if (y, m) == REEXPORT_MONTH:
                self.reexport_keep.append((day, o))
        self.orders.flush(key)
        if (export_date.year, export_date.month) == (REEXPORT_ON.year, REEXPORT_ON.month):
            if self.reexport_keep:
                rkey = f"export_date={REEXPORT_ON.isoformat()}"
                for day, o in self.reexport_keep:
                    t = self._order_table(o, REEXPORT_ON, day, final=True)
                    self.truth["order_lines_reexported"] += t.num_rows
                    self.orders.add(rkey, t, compression="snappy")
                self.orders.flush(rkey)
                self.reexport_keep = []

    # ---- reference data ----------------------------------------------------
    def write_reference(self):
        ref = self.out / "reference"
        ref.mkdir(parents=True, exist_ok=True)
        pq.write_table(self.w.product_table(), ref / "products.parquet")
        with open(ref / "promotions.csv", "w", newline="", encoding="utf-8") as f:
            wr = csv.writer(f)
            wr.writerow(["promo_code", "promo_name", "category", "hero_product_id",
                         "discount_pct", "starts_at_local", "ends_at_local"])
            for p in self.w.promos:
                wr.writerow([p["promo_code"], p["promo_name"], p["category"],
                             int(self.w.pid[p["hero"]]), p["discount_pct"],
                             p["start"].strftime("%Y-%m-%d %H:%M"),
                             p["end"].strftime("%Y-%m-%d %H:%M")])

    def write_corrections(self):
        d = self.out / "corrections"
        d.mkdir(parents=True, exist_ok=True)
        rng = np.random.default_rng([self.w.seed, 9])
        rows = [(f"KK-{no + 1_000_000}", ln, f"{amt:.2f}",
                 "promo discount not recorded on app orders") for no, ln, amt in self.corrections]
        # Finance also pasted in a few lines from another spreadsheet
        for _ in range(5):
            rows.append((f"KK-{int(rng.integers(90_000_000, 99_000_000))}", 1,
                         f"{float(rng.integers(5, 400)):.2f}", "customer complaint refund"))
        if len(rows) > 10:
            for j in rng.choice(len(rows) - 5, 2, replace=False):
                rows.append(rows[int(j)])
        order = rng.permutation(len(rows))
        with open(d / "finance_corrections.csv", "w", newline="", encoding="utf-8") as f:
            wr = csv.writer(f)
            wr.writerow(["order_id", "line_no", "correct_discount_ghs", "reason",
                         "raised_on"])
            for i in order:
                r = rows[int(i)]
                wr.writerow([r[0], r[1], r[2], r[3], "2026-09-18"])
        self.truth["correction_rows"] = len(rows)


def main() -> int:
    ap = argparse.ArgumentParser(
        description="Kloud Kart two-year history export (clickstream + orders).",
        epilog="Run as shipped. Your cohort name is the seed: same cohort, same data.")
    ap.add_argument("--cohort", required=True,
                    help="your cohort name, as given to you. Seeds the data.")
    ap.add_argument("--out", type=Path, default=Path("./data"),
                    help="output folder (must be empty or not exist)")
    ap.add_argument("--scale", type=float, default=1.0,
                    help="volume multiplier; 1.0 is the real history, 0.02 for development")
    ap.add_argument("--emit-truth", type=Path, help=argparse.SUPPRESS)   # instructor use
    args = ap.parse_args()

    if not (0.001 <= args.scale <= 2.0):
        ap.error("--scale must be between 0.001 and 2.0")
    if args.out.exists() and any(args.out.iterdir()):
        ap.error(f"{args.out} is not empty; choose a new folder")
    args.out.mkdir(parents=True, exist_ok=True)

    print(f"Kloud Kart history export v{VERSION}  cohort={args.cohort!r}  "
          f"scale={args.scale}", file=sys.stderr)
    t0 = time.time()
    world = World(args.cohort, args.scale)
    gen = Generator(world, args.out)
    gen.write_reference()
    gen.run()
    gen.write_corrections()
    total = sum(p.stat().st_size for p in args.out.rglob("*") if p.is_file())
    files = sum(1 for p in args.out.rglob("*.parquet"))
    print(f"done in {time.time() - t0:,.0f}s: {files:,} Parquet files, "
          f"{total / 1e9:.2f} GB under {args.out}", file=sys.stderr)
    if args.emit_truth:
        truth = dict(gen.truth, cohort=args.cohort, scale=args.scale,
                     parquet_files=files, bytes=total, seconds=round(time.time() - t0))
        args.emit_truth.write_text(json.dumps(truth, indent=2))
        print(f"truth -> {args.emit_truth}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
