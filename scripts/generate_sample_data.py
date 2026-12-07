#!/usr/bin/env python3
"""Generate deterministic sample data and validate against contract rules.

Generates:
  - sample-data/catalog/generated/: gzipped CSV parts + .done manifest
  - sample-data/pricing/generated/: paginated JSON responses
  - sample-data/ecommerce/generated/: JSONL Pub/Sub events (valid, duplicate, late, invalid)
"""

import argparse
import csv
import gzip
import io
import json
import math
import re
import uuid
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SAMPLE_DIR = ROOT / "sample-data"

BRANDS = ["Samsung", "LG", "Sony", "Apple", "Bosch", "Philips", "Dyson", "Lenovo"]
CATEGORIES = ["TV", "Audio", "Smartphone", "Laptop", "Appliance"]
AVAILABILITIES = ["IN_STOCK", "OUT_OF_STOCK", "PREORDER"]


def make_ean(index: int) -> str:
    """Deterministic 13-digit EAN; index 4821 matches the Samsung QLED TV example."""
    if index == 4821:
        return "8806095123456"
    return f"880609{index:07d}"[:13]


def build_catalog_row(index: int, timestamp: str) -> dict:
    if index == 4821:
        return {
            "product_id": "PRD-004821",
            "ean": "8806095123456",
            "name": 'Samsung QLED TV 55" Q70D 4K',
            "brand": "Samsung",
            "category": "TV",
            "specifications": json.dumps({"screen_size_in": 55, "resolution": "4K", "panel": "QLED"}),
            "is_active": "true",
            "updated_at": timestamp,
        }
    brand = BRANDS[index % len(BRANDS)]
    category = CATEGORIES[index % len(CATEGORIES)]
    return {
        "product_id": f"PRD-{index:06d}",
        "ean": make_ean(index),
        "name": f"{brand} {category} Model {index}",
        "brand": brand,
        "category": category,
        "specifications": json.dumps({"series": f"S-{index % 100}", "warranty_months": 24}),
        "is_active": "true",
        "updated_at": timestamp,
    }


def generate_catalog(total_rows: int, split_rows: int, load_type: str, ts_compact: str, ts_iso: str) -> list[dict]:
    out_dir = SAMPLE_DIR / "catalog" / "generated"
    out_dir.mkdir(parents=True, exist_ok=True)
    for old in out_dir.glob("*"):
        old.unlink()

    rows: list[dict] = []
    # Always include PRD-004821 first, then sequential IDs
    rows.append(build_catalog_row(4821, ts_iso))
    idx = 1
    while len(rows) < total_rows:
        if idx != 4821:
            rows.append(build_catalog_row(idx, ts_iso))
        idx += 1

    part_count = max(1, math.ceil(len(rows) / split_rows))
    file_names: list[str] = []
    fieldnames = ["product_id", "ean", "name", "brand", "category", "specifications", "is_active", "updated_at"]

    for part in range(part_count):
        chunk = rows[part * split_rows : (part + 1) * split_rows]
        fname = f"product_{load_type}_{ts_compact}_{part + 1:03d}.csv.gz"
        file_names.append(fname)
        buf = io.StringIO()
        writer = csv.DictWriter(buf, fieldnames=fieldnames, lineterminator="\n")
        writer.writeheader()
        writer.writerows(chunk)
        with gzip.open(out_dir / fname, "wb") as gz:
            gz.write(buf.getvalue().encode("utf-8"))

    manifest = {
        "object": "product",
        "load_type": load_type,
        "files": file_names,
        "row_count": len(rows),
    }
    manifest_name = f"product_{load_type}_{ts_compact}.done"
    (out_dir / manifest_name).write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    return rows


def generate_pricing(rows: list[dict], page_size: int) -> None:
    out_dir = SAMPLE_DIR / "pricing" / "generated"
    out_dir.mkdir(parents=True, exist_ok=True)
    for old in out_dir.glob("*"):
        old.unlink()

    items = []
    for i, row in enumerate(rows):
        pid = row["product_id"]
        price = 699.00 if pid == "PRD-004821" else round(49.90 + (i % 500) * 3.5, 2)
        items.append(
            {
                "product_id": pid,
                "price": price,
                "currency": "EUR",
                "valid_from": "2024-11-01",
                "valid_to": None,
            }
        )

    total_pages = max(1, math.ceil(len(items) / page_size))
    for page in range(1, total_pages + 1):
        chunk = items[(page - 1) * page_size : page * page_size]
        payload = {
            "page": page,
            "page_size": page_size,
            "total_pages": total_pages,
            "items": chunk,
        }
        (out_dir / f"prices_page_{page:03d}.json").write_text(
            json.dumps(payload, indent=2) + "\n", encoding="utf-8"
        )


def generate_ecommerce_events(rows: list[dict], count: int) -> None:
    out_dir = SAMPLE_DIR / "ecommerce" / "generated"
    out_dir.mkdir(parents=True, exist_ok=True)
    events_path = out_dir / "events.jsonl"

    events = []
    # Canonical Samsung TV event from docs
    canon_id = "7c1f0c2e-3b8e-4c55-9d7e-1f2a6b9c0a11"
    events.append(
        {
            "event_id": canon_id,
            "event_type": "PRODUCT_AVAILABILITY_CHANGED",
            "event_version": "1.0",
            "event_timestamp": "2024-11-05T14:32:10Z",
            "source": "ecommerce",
            "payload": {
                "web_product_id": "WEB-Q70D-55",
                "ean": "8806095123456",
                "availability": "IN_STOCK",
                "promotion_flag": True,
                "web_description": "Smart TV 55 inch QLED 4K",
            },
        }
    )

    for i in range(1, min(count, len(rows))):
        row = rows[i]
        events.append(
            {
                "event_id": str(uuid.uuid5(uuid.NAMESPACE_DNS, f"dp-evt-{i}")),
                "event_type": "PRODUCT_AVAILABILITY_CHANGED",
                "event_version": "1.0",
                "event_timestamp": f"2024-11-05T14:{i % 60:02d}:00Z",
                "source": "ecommerce",
                "payload": {
                    "web_product_id": f"WEB-{i:06d}",
                    "ean": row["ean"],
                    "availability": AVAILABILITIES[i % len(AVAILABILITIES)],
                    "promotion_flag": (i % 5 == 0),
                    "web_description": f"Web description for {row['name']}",
                },
            }
        )

    # Duplicate event_id + late event + invalid event for DLQ testing
    events.append(events[0])
    events.append(
        {
            "event_id": str(uuid.uuid5(uuid.NAMESPACE_DNS, "dp-evt-late")),
            "event_type": "PRODUCT_AVAILABILITY_CHANGED",
            "event_version": "1.0",
            "event_timestamp": "2024-11-01T00:00:00Z",
            "source": "ecommerce",
            "payload": {
                "web_product_id": "WEB-Q70D-55",
                "ean": "8806095123456",
                "availability": "OUT_OF_STOCK",
                "promotion_flag": False,
                "web_description": "Stale event should be ignored by core timestamp check",
            },
        }
    )
    events.append(
        {
            "event_id": str(uuid.uuid5(uuid.NAMESPACE_DNS, "dp-evt-invalid")),
            "event_type": "PRODUCT_AVAILABILITY_CHANGED",
            "event_version": "1.0",
            "event_timestamp": "2024-11-05T15:00:00Z",
            "source": "ecommerce",
            "payload": {
                "web_product_id": "WEB-BAD-EAN",
                "ean": "BAD_EAN",
                "availability": "IN_STOCK",
                "promotion_flag": False,
                "web_description": "Invalid EAN routed to DLQ",
            },
        }
    )

    with events_path.open("w", encoding="utf-8", newline="\n") as f:
        for ev in events:
            f.write(json.dumps(ev) + "\n")


def generate_customers(total_rows: int, split_rows: int, load_type: str, ts_compact: str, ts_iso: str) -> list[dict]:
    out_dir = SAMPLE_DIR / "customer" / "generated"
    out_dir.mkdir(parents=True, exist_ok=True)
    for old in out_dir.glob("*"):
        old.unlink()

    first_names = ["Camille", "Lucas", "Sofia", "Youssef", "Emma", "Noah", "Chloe", "Adam"]
    last_names = ["Martin", "Bernard", "Dupont", "Benali", "Moreau", "Laurent", "Garcia", "Petit"]
    cities = ["Paris", "Lyon", "Marseille", "Toulouse", "Nice", "Nantes"]

    rows: list[dict] = []
    for i in range(1, total_rows + 1):
        fn = first_names[i % len(first_names)]
        ln = last_names[i % len(last_names)]
        city = cities[i % len(cities)]
        rows.append(
            {
                "customer_id": f"CUS-{i:06d}",
                "first_name": fn,
                "last_name": ln,
                "email": f"{fn.lower()}.{ln.lower()}.{i}@example.com",
                "phone": f"+336{i:08d}"[:12],
                "address": f"{i} Rue de Rivoli, {city}",
                "is_active": "true",
                "updated_at": ts_iso,
            }
        )

    part_count = max(1, math.ceil(len(rows) / split_rows))
    file_names: list[str] = []
    fieldnames = ["customer_id", "first_name", "last_name", "email", "phone", "address", "is_active", "updated_at"]

    for part in range(part_count):
        chunk = rows[part * split_rows : (part + 1) * split_rows]
        fname = f"customer_{load_type}_{ts_compact}_{part + 1:03d}.csv.gz"
        file_names.append(fname)
        buf = io.StringIO()
        writer = csv.DictWriter(buf, fieldnames=fieldnames, lineterminator="\n")
        writer.writeheader()
        writer.writerows(chunk)
        with gzip.open(out_dir / fname, "wb") as gz:
            gz.write(buf.getvalue().encode("utf-8"))

    manifest = {
        "object": "customer",
        "load_type": load_type,
        "files": file_names,
        "row_count": len(rows),
    }
    (out_dir / f"customer_{load_type}_{ts_compact}.done").write_text(
        json.dumps(manifest, indent=2) + "\n", encoding="utf-8"
    )
    return rows


def generate_customer_events(customer_rows: list[dict], count: int) -> None:
    out_dir = SAMPLE_DIR / "customer" / "generated"
    events_path = out_dir / "customer_events.jsonl"
    statuses = ["ACTIVE", "ACTIVE", "SUSPENDED"]

    events = []
    for i, row in enumerate(customer_rows[:count]):
        events.append(
            {
                "event_id": str(uuid.uuid5(uuid.NAMESPACE_DNS, f"dp-cust-evt-{i}")),
                "event_type": "CUSTOMER_ACCOUNT_CREATED" if i == 0 else "CUSTOMER_ACCOUNT_UPDATED",
                "event_version": "1.0",
                "event_timestamp": f"2024-11-05T15:{i % 60:02d}:00Z",
                "source": "ecommerce",
                "payload": {
                    "web_account_id": f"WEB-ACC-{i + 1:06d}",
                    "email": f"  {row['email'].upper()}  " if i % 2 == 0 else row["email"],
                    "account_created_at": "2024-11-01T10:00:00Z",
                    "account_status": statuses[i % len(statuses)],
                    "web_preferences": {"newsletter": (i % 2 == 0), "locale": "fr-FR"},
                },
            }
        )

    # Duplicate + late + invalid email for DLQ testing
    events.append(events[0])
    events.append(
        {
            "event_id": str(uuid.uuid5(uuid.NAMESPACE_DNS, "dp-cust-evt-late")),
            "event_type": "CUSTOMER_ACCOUNT_UPDATED",
            "event_version": "1.0",
            "event_timestamp": "2024-10-01T00:00:00Z",
            "source": "ecommerce",
            "payload": {
                "web_account_id": "WEB-ACC-000001",
                "email": customer_rows[0]["email"],
                "account_created_at": "2024-10-01T00:00:00Z",
                "account_status": "CLOSED",
                "web_preferences": {"newsletter": False},
            },
        }
    )
    events.append(
        {
            "event_id": str(uuid.uuid5(uuid.NAMESPACE_DNS, "dp-cust-evt-invalid")),
            "event_type": "CUSTOMER_ACCOUNT_CREATED",
            "event_version": "1.0",
            "event_timestamp": "2024-11-05T16:00:00Z",
            "source": "ecommerce",
            "payload": {
                "web_account_id": "WEB-ACC-BAD",
                "email": "not-an-email",
                "account_created_at": "2024-11-05T16:00:00Z",
                "account_status": "ACTIVE",
                "web_preferences": {},
            },
        }
    )

    with events_path.open("w", encoding="utf-8", newline="\n") as f:
        for ev in events:
            f.write(json.dumps(ev) + "\n")


def validate_generated() -> None:
    pid_re = re.compile(r"^PRD-[0-9]{6,}$")
    cid_re = re.compile(r"^CUS-[0-9]{6,}$")
    ean_re = re.compile(r"^[0-9]{13}$")
    email_re = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")

    cat_dir = SAMPLE_DIR / "catalog" / "generated"
    done_files = list(cat_dir.glob("*.done"))
    assert len(done_files) == 1, f"Expected 1 .done file, found {len(done_files)}"
    manifest = json.loads(done_files[0].read_text(encoding="utf-8"))
    assert manifest["object"] == "product"
    assert manifest["load_type"] in ("full", "delta")

    counted = 0
    for fname in manifest["files"]:
        with gzip.open(cat_dir / fname, "rt", encoding="utf-8") as gz:
            reader = csv.DictReader(gz)
            for row in reader:
                assert pid_re.match(row["product_id"]), f"Bad product_id: {row['product_id']}"
                assert ean_re.match(row["ean"]), f"Bad ean: {row['ean']}"
                assert row["name"].strip()
                counted += 1
    assert counted == manifest["row_count"], f"Count mismatch: {counted} vs {manifest['row_count']}"

    price_files = sorted((SAMPLE_DIR / "pricing" / "generated").glob("prices_page_*.json"))
    assert price_files, "No pricing pages generated"
    for pf in price_files:
        data = json.loads(pf.read_text(encoding="utf-8"))
        for item in data["items"]:
            assert pid_re.match(item["product_id"])
            assert item["price"] > 0
            assert item["currency"] in ("EUR", "USD", "GBP")

    evt_file = SAMPLE_DIR / "ecommerce" / "generated" / "events.jsonl"
    lines = evt_file.read_text(encoding="utf-8").splitlines()
    assert len(lines) >= 3
    valid_count = 0
    invalid_count = 0
    for line in lines:
        ev = json.loads(line)
        if ean_re.match(ev["payload"]["ean"]):
            valid_count += 1
        else:
            invalid_count += 1
    assert valid_count >= 2 and invalid_count == 1

    cust_dir = SAMPLE_DIR / "customer" / "generated"
    cust_done_files = list(cust_dir.glob("*.done"))
    assert len(cust_done_files) == 1, f"Expected 1 customer .done file, found {len(cust_done_files)}"
    cust_manifest = json.loads(cust_done_files[0].read_text(encoding="utf-8"))
    assert cust_manifest["object"] == "customer"
    cust_counted = 0
    for fname in cust_manifest["files"]:
        with gzip.open(cust_dir / fname, "rt", encoding="utf-8") as gz:
            for row in csv.DictReader(gz):
                assert cid_re.match(row["customer_id"]), f"Bad customer_id: {row['customer_id']}"
                assert email_re.match(row["email"]), f"Bad email: {row['email']}"
                cust_counted += 1
    assert cust_counted == cust_manifest["row_count"]

    cust_evt_lines = (cust_dir / "customer_events.jsonl").read_text(encoding="utf-8").splitlines()
    cust_valid = sum(1 for l in cust_evt_lines if email_re.match(json.loads(l)["payload"]["email"].strip()))
    cust_invalid = len(cust_evt_lines) - cust_valid
    assert cust_valid >= 2 and cust_invalid == 1

    print(
        f"Validated: {counted} catalog rows, {len(price_files)} pricing pages, "
        f"{valid_count} valid + {invalid_count} invalid product events, "
        f"{cust_counted} customer rows, {cust_valid} valid + {cust_invalid} invalid customer events."
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate data-platform sample data")
    parser.add_argument("--catalog-rows", type=int, default=2000, help="Number of catalog products (use 150000 for full scale)")
    parser.add_argument("--customer-rows", type=int, default=1000, help="Number of CRM customers")
    parser.add_argument("--split-rows", type=int, default=1000, help="Max rows per gzipped CSV part")
    parser.add_argument("--load-type", choices=["full", "delta"], default="full")
    parser.add_argument("--page-size", type=int, default=500, help="Pricing API page size")
    parser.add_argument("--events", type=int, default=100, help="Number of valid ecommerce events")
    args = parser.parse_args()

    ts_compact = "20241105T020000Z"
    ts_iso = datetime(2024, 11, 5, 2, 0, 0, tzinfo=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    rows = generate_catalog(args.catalog_rows, args.split_rows, args.load_type, ts_compact, ts_iso)
    generate_pricing(rows, args.page_size)
    generate_ecommerce_events(rows, args.events)
    cust_rows = generate_customers(args.customer_rows, args.split_rows, args.load_type, ts_compact, ts_iso)
    generate_customer_events(cust_rows, min(args.events, len(cust_rows)))
    validate_generated()


if __name__ == "__main__":
    main()
