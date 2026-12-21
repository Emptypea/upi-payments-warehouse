import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    from pyspark.sql import SparkSession
    s = (SparkSession.builder.master("local[2]").appName("upi-tests")
         .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("wh")))
         .config("spark.sql.shuffle.partitions", "2")
         .config("spark.ui.enabled", "false")
         .config("spark.sql.session.timeZone", "UTC")
         .getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


# ---------------- synthetic PhonePe-Pulse-shaped fixture ----------------
STATES = {
    "goa": {"north goa": (1000, 1_500_000.0, 800, 90), "south goa": (500, 600_000.0, 400, 40)},
    "sikkim": {"gangtok": (300, 450_000.0, 200, 30), "namchi": (100, 90_000.0, 90, 8)},
}
QUARTERS = [(2024, 1), (2024, 2)]
CATEGORY_SPLIT = {"P2P": 0.3, "Retail": 0.6, "Utility": 0.1}


def _w(root: Path, rel: str, data: dict):
    p = root / "data" / rel
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps({"success": True, "code": "SUCCESS", "data": data, "responseTimestamp": 1700000000000}))


def _split(total):
    parts = {k: int(total * v) for k, v in CATEGORY_SPLIT.items()}
    parts["P2P"] += total - sum(parts.values())
    return parts


def write_fixture(root: Path, mutate=None) -> Path:
    """Write a small, internally consistent Pulse-shaped dataset. `mutate(state, district, q, vals)`
    may return modified (count, amount, users, merchants) or a new district name to inject defects."""
    for (y, q) in QUARTERS:
        scale = q  # quarter 2 doubles volumes
        country_cat = {k: 0 for k in CATEGORY_SPLIT}
        country_map, country_users, country_merch = [], 0, 0
        for state, districts in STATES.items():
            rows = []
            for dname, (c, a, u, m) in districts.items():
                c, a, u, m = c * scale, a * scale, u * scale, m * scale
                rows.append([dname, c, a, u, m])
            state_cnt = sum(r[1] for r in rows)
            state_amt = sum(r[2] for r in rows)
            if mutate:
                for r in rows:
                    mutate(state, r, (y, q))
            base = f"country/india/state/{state}/{y}/{q}.json"
            cats = _split(state_cnt)
            for k, v in cats.items():
                country_cat[k] += v
            _w(root, f"aggregated/transaction/{base}", {"transactionData": [
                {"name": k, "paymentInstruments": [{"type": "TOTAL", "count": v}]} for k, v in cats.items()]})
            users, merch = sum(r[3] for r in rows), sum(r[4] for r in rows)
            country_users += users
            country_merch += merch
            _w(root, f"aggregated/user/{base}", {"aggregated": {"registeredCount": users}})
            _w(root, f"aggregated/merchant/{base}", {"aggregated": {"registeredCount": merch}})
            _w(root, f"map/transaction/hover/{base}", {"hoverDataList": [
                {"name": f"{r[0]} district", "metric": [{"type": "TOTAL", "count": r[1], "amount": r[2]}]} for r in rows]})
            _w(root, f"map/user/hover/{base}", {"hoverData": {f"{r[0]} district": {"registeredCount": r[3]} for r in rows}})
            _w(root, f"map/merchant/hover/{base}", {"hoverData": {f"{r[0]} district": {"registeredCount": r[4]} for r in rows}})
            ranked = sorted(rows, key=lambda r: -r[1])
            _w(root, f"top/transaction/{base}", {"states": None, "districts": [
                {"entityName": f"{r[0]} district", "metric": {"type": "TOTAL", "count": r[1]}} for r in ranked]})
            country_map.append({"name": state.replace("-", " "),
                                "metric": [{"type": "TOTAL", "count": state_cnt, "amount": state_amt}]})
        cbase = f"country/india/{y}/{q}.json"
        _w(root, f"aggregated/transaction/{cbase}", {"transactionData": [
            {"name": k, "paymentInstruments": [{"type": "TOTAL", "count": v}]} for k, v in country_cat.items()]})
        _w(root, f"aggregated/user/{cbase}", {"aggregated": {"registeredCount": country_users}})
        _w(root, f"aggregated/merchant/{cbase}", {"aggregated": {"registeredCount": country_merch}})
        _w(root, f"map/transaction/hover/{cbase}", {"hoverDataList": country_map})
    return root / "data"


@pytest.fixture
def make_settings(tmp_path):
    from upi_warehouse.config import Settings
    counter = {"n": 0}

    def _make(raw_path: Path):
        counter["n"] += 1
        suffix = f"{tmp_path.name.replace('-', '_')}_{counter['n']}"
        return Settings(raw_path=str(raw_path), table_format="parquet",
                        bronze_schema=f"b_{suffix}", silver_schema=f"s_{suffix}", gold_schema=f"g_{suffix}")
    return _make
