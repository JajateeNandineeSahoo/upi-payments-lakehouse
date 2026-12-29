"""Synthetic UPI-style source data with deliberate quality and performance problems.

All names and IDs are fictional. The same inputs always give the same output,
so a rerun overwrites a file instead of creating new data.
"""
import csv
import random
from datetime import date, datetime, time, timedelta
from pathlib import Path

from .config import Config

CITIES = ["Bengaluru", "Mumbai", "Delhi", "Hyderabad", "Pune", "Chennai", "Bhubaneswar", "Kolkata"]
CATEGORIES = ["grocery", "food", "fuel", "electronics", "travel", "pharmacy"]
STATUSES = ["SUCCESS", "FAILED", "PENDING"]


def _day_number(cfg: Config, run_date: date) -> int:
    day = (run_date - cfg.start_date).days
    if day < 0:
        raise ValueError(f"run_date must be on or after {cfg.start_date}")
    return day


def customers(cfg: Config, run_date: date) -> list[dict]:
    """Full daily snapshot. About 2% of customers move city each day (for SCD2)."""
    base = random.Random(f"{cfg.seed}-customers")
    rows = [
        {"customer_id": f"C{i:05d}", "name": f"Customer {i}",
         "city": base.choice(CITIES), "updated_date": cfg.start_date.isoformat()}
        for i in range(1, cfg.n_customers + 1)
    ]
    for day in range(1, _day_number(cfg, run_date) + 1):
        rng = random.Random(f"{cfg.seed}-customers-{day}")
        for row in rng.sample(rows, k=max(1, len(rows) // 50)):
            row["city"] = rng.choice([c for c in CITIES if c != row["city"]])
            row["updated_date"] = (cfg.start_date + timedelta(days=day)).isoformat()
    return rows


def merchants(cfg: Config, run_date: date) -> list[dict]:
    """Full daily snapshot. One merchant changes category each day."""
    base = random.Random(f"{cfg.seed}-merchants")
    rows = [
        {"merchant_id": f"M{i:04d}", "merchant_name": f"Merchant {i}",
         "category": base.choice(CATEGORIES), "city": base.choice(CITIES),
         "updated_date": cfg.start_date.isoformat()}
        for i in range(1, cfg.n_merchants + 1)
    ]
    for day in range(1, _day_number(cfg, run_date) + 1):
        rng = random.Random(f"{cfg.seed}-merchants-{day}")
        row = rng.choice(rows)
        row["category"] = rng.choice([c for c in CATEGORIES if c != row["category"]])
        row["updated_date"] = (cfg.start_date + timedelta(days=day)).isoformat()
    return rows


def transactions(cfg: Config, run_date: date, batch: int) -> list[dict]:
    day = _day_number(cfg, run_date)
    rng = random.Random(f"{cfg.seed}-txn-{run_date}-{batch}")
    midnight = datetime.combine(run_date, time())
    rows = []
    for i in range(cfg.txns_per_batch):
        event_time = midnight + timedelta(seconds=rng.randrange(86400))
        if rng.random() < 0.03:  # late arrival from an earlier day
            event_time -= timedelta(days=rng.randint(1, 2))
        row = {
            "txn_id": f"T{run_date:%Y%m%d}-{batch:02d}-{i:06d}",
            "customer_id": f"C{rng.randint(1, cfg.n_customers):05d}",
            "merchant_id": (f"M{rng.randint(1, cfg.hot_merchants):04d}"
                            if rng.random() < cfg.skew_share
                            else f"M{rng.randint(1, cfg.n_merchants):04d}"),
            "amount": round(rng.lognormvariate(5.5, 1.2), 2),
            "status": rng.choices(STATUSES, weights=[92, 6, 2])[0],
            "event_time": event_time.isoformat() + "+05:30",
        }
        if rng.random() < 0.01:
            row["customer_id"] = None            # missing key
        if rng.random() < 0.01:
            row["amount"] = -row["amount"]       # invalid value
        if rng.random() < 0.005:
            row["merchant_id"] = "M9999"         # unknown merchant
        if day >= 2:                             # schema change from day 3
            row["device_type"] = rng.choice(["android", "ios"])
        rows.append(row)
    rows += [dict(r) for r in rng.sample(rows, k=len(rows) // 50)]  # ~2% duplicates
    rng.shuffle(rows)
    return rows


def fraud_burst(cfg: Config, run_date: date) -> list[dict]:
    """A few customers make 6-8 quick payments within 4 minutes (for the velocity rule)."""
    day = _day_number(cfg, run_date)
    rng = random.Random(f"{cfg.seed}-fraud-{run_date}")
    midnight = datetime.combine(run_date, time())
    rows = []
    for c in rng.sample(range(1, cfg.n_customers + 1), cfg.n_fraud_customers):
        start = midnight + timedelta(seconds=rng.randrange(3600, 82800))
        for _ in range(rng.randint(6, 8)):
            row = {
                "txn_id": f"T{run_date:%Y%m%d}-99-{len(rows):06d}",
                "customer_id": f"C{c:05d}",
                "merchant_id": f"M{rng.randint(cfg.hot_merchants + 1, cfg.n_merchants):04d}",
                "amount": round(rng.uniform(2000, 9000), 2),
                "status": "SUCCESS",
                "event_time": (start + timedelta(seconds=rng.randrange(240))).isoformat() + "+05:30",
            }
            if day >= 2:
                row["device_type"] = rng.choice(["android", "ios"])
            rows.append(row)
    return rows


def settlements(cfg: Config, run_date: date, txns: list[dict]) -> list[dict]:
    """Bank settlement file (Parquet source). Used later for a large-to-large join.

    ~1% of successful payments are never settled and ~0.5% settle for a wrong amount.
    """
    rng = random.Random(f"{cfg.seed}-settle-{run_date}")
    seen, rows = set(), []
    for t in txns:
        if t["status"] != "SUCCESS" or t["amount"] <= 0 or t["txn_id"] in seen:
            continue
        seen.add(t["txn_id"])
        if rng.random() < 0.01:
            continue
        amount = t["amount"] + (rng.choice([-1, 1]) * 5.0 if rng.random() < 0.005 else 0.0)
        rows.append({"settlement_id": f"S-{t['txn_id']}", "txn_id": t["txn_id"],
                     "settled_amount": round(amount, 2),
                     "settlement_date": (run_date + timedelta(days=1)).isoformat()})
    return rows


def _write_csv(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def _write_parquet(path: Path, rows: list[dict]) -> None:
    import pyarrow as pa  # preinstalled on Databricks; imported here so other code runs without it
    import pyarrow.parquet as pq
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist(rows), path)


def write_day(cfg: Config, root: str, run_date: date, batches: int = 3) -> list[str]:
    """Write one day of source files under root and return their paths.

    customers -> CSV, merchants -> Parquet, transactions -> CSV (several batches plus a
    small fraud-burst file), 
    settlements -> Parquet.
    """
    base, stamp, written = Path(root), f"{run_date:%Y%m%d}", []

    path = base / "customers" / f"customers_{stamp}.csv"
    _write_csv(path, customers(cfg, run_date)); written.append(str(path))

    path = base / "merchants" / f"merchants_{stamp}.parquet"
    _write_parquet(path, merchants(cfg, run_date)); written.append(str(path))

    all_txns = []
    for batch in range(1, batches + 1):
        rows = transactions(cfg, run_date, batch)
        all_txns += rows
        path = base / "transactions" / f"txn_{stamp}_{batch:02d}.csv"
        _write_csv(path, rows); written.append(str(path))

    fraud = fraud_burst(cfg, run_date)
    all_txns += fraud
    path = base / "transactions" / f"txn_{stamp}_99.csv"
    _write_csv(path, fraud); written.append(str(path))

    path = base / "settlements" / f"settlements_{stamp}.parquet"
    _write_parquet(path, settlements(cfg, run_date, all_txns)); written.append(str(path))
    return written
