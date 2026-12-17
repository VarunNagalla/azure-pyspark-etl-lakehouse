"""Synthetic claims / EHR-like data generator.

Produces daily landing files in the same shape an upstream system would drop into
ADLS Gen2 (or a local folder):

    landing/members/YYYY/MM/DD/members_YYYYMMDD.csv     full member snapshot (CSV)
    landing/claims/YYYY/MM/DD/claims_YYYYMMDD.csv       new claim lines (CSV)
    landing/encounters/YYYY/MM/DD/encounters_YYYYMMDD.json  EHR-style nested JSON lines

Every value is fake. Names come from a tiny made-up list, phone numbers use the
fictional 555-01xx range, and IDs are sequential. Day 2+ snapshots change some
members' plan / address so the SCD Type 2 logic has history to track, and a few
deliberately bad rows are added so the validation layer has something to reject.

    python -m lakehouse.generator --out data/landing --start 2025-01-01 --days 3
"""
from __future__ import annotations

import argparse
import csv
import json
import random
from datetime import date, timedelta
from pathlib import Path

FIRST = ["Alex", "Jordan", "Taylor", "Morgan", "Casey", "Riley", "Avery", "Quinn", "Jamie", "Drew"]
LAST = ["Rivera", "Patel", "Nguyen", "Kim", "Okafor", "Novak", "Haddad", "Silva", "Larsen", "Mehta"]
PLANS = ["PPO Gold", "PPO Silver", "HMO Basic", "Medicare Advantage", "Medicaid Managed"]
ZIPS = ["60601", "60614", "60440", "60532", "46320", "53140"]
CPT = {"99213": 110.0, "99214": 165.0, "99285": 620.0, "93000": 45.0, "80053": 32.0, "71046": 95.0}
ICD10 = ["E11.9", "I10", "J44.9", "I50.9", "M54.5", "J06.9", "N39.0", "Z00.00"]
POS = {"11": "Office", "23": "Emergency Room", "21": "Inpatient", "02": "Telehealth"}
STATUS = ["PAID", "PAID", "PAID", "PAID", "DENIED", "PENDING"]


def _member(rng: random.Random, i: int) -> dict:
    return {
        "member_id": f"M{i:06d}",
        "first_name": rng.choice(FIRST),
        "last_name": rng.choice(LAST),
        "dob": (date(1945, 1, 1) + timedelta(days=rng.randint(0, 27000))).isoformat(),
        "gender": rng.choice(["F", "M"]),
        "phone": f"312-555-01{rng.randint(0, 99):02d}",
        "zip": rng.choice(ZIPS),
        "plan_name": rng.choice(PLANS),
    }


def generate(out: Path, start: date, days: int, members: int = 300,
             claims_per_day: int = 400, seed: int = 42, inject_bad_rows: bool = True) -> list[date]:
    rng = random.Random(seed)
    roster = [_member(rng, i) for i in range(1, members + 1)]
    npis = [f"9{rng.randint(10**8, 10**9 - 1)}" for _ in range(40)]  # 9-prefix: not a real NPI range
    claim_seq = enc_seq = 0
    batch_dates = []

    for d in range(days):
        day = start + timedelta(days=d)
        batch_dates.append(day)
        stamp, sub = day.strftime("%Y%m%d"), day.strftime("%Y/%m/%d")

        # --- members: full snapshot; from day 2, ~5% change plan or zip (drives SCD2) ---
        if d > 0:
            for m in rng.sample(roster, k=max(1, members // 20)):
                if rng.random() < 0.5:
                    m["plan_name"] = rng.choice([p for p in PLANS if p != m["plan_name"]])
                else:
                    m["zip"] = rng.choice([z for z in ZIPS if z != m["zip"]])
        _write_csv(out / "members" / sub / f"members_{stamp}.csv", roster)

        # --- claims ---
        claims = []
        for _ in range(claims_per_day):
            claim_seq += 1
            cpt = rng.choice(list(CPT))
            billed = round(CPT[cpt] * rng.uniform(0.9, 2.5), 2)
            status = rng.choice(STATUS)
            allowed = round(billed * rng.uniform(0.5, 0.85), 2)
            claims.append({
                "claim_id": f"C{claim_seq:08d}",
                "claim_line": 1,
                "member_id": rng.choice(roster)["member_id"],
                "provider_npi": rng.choice(npis),
                "service_date": (day - timedelta(days=rng.randint(1, 45))).isoformat(),
                "cpt_code": cpt,
                "icd10_code": rng.choice(ICD10),
                "place_of_service": rng.choice(list(POS)),
                "billed_amount": f"{billed:.2f}",
                "allowed_amount": f"{allowed:.2f}",
                "paid_amount": f"{(allowed * rng.uniform(0.8, 1.0) if status == 'PAID' else 0):.2f}",
                "claim_status": status,
            })
        if inject_bad_rows:
            claims.append({**claims[0]})                                   # duplicate claim line
            claims.append({**claims[1], "claim_id": f"C9{d:07d}1", "member_id": ""})        # missing member
            claims.append({**claims[2], "claim_id": f"C9{d:07d}2", "billed_amount": "-50.00"})  # negative
            claims.append({**claims[3], "claim_id": f"C9{d:07d}3", "claim_status": "UNKNOWN"})  # bad domain
            claims.append({**claims[4], "claim_id": f"C9{d:07d}4", "member_id": "M999999"})     # orphan
        _write_csv(out / "claims" / sub / f"claims_{stamp}.csv", claims)

        # --- EHR-like encounters (nested JSON lines) ---
        path = out / "encounters" / sub / f"encounters_{stamp}.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("w", encoding="utf-8") as f:
            for _ in range(claims_per_day // 4):
                enc_seq += 1
                pos = rng.choice(list(POS))
                enc_day = day - timedelta(days=rng.randint(0, 3))
                f.write(json.dumps({
                    "encounter_id": f"E{enc_seq:08d}",
                    "member_id": rng.choice(roster)["member_id"],
                    "encounter_ts": f"{enc_day.isoformat()}T{rng.randint(7, 19):02d}:00:00",
                    "setting": POS[pos],
                    "diagnoses": [{"code": c, "rank": r + 1}
                                  for r, c in enumerate(rng.sample(ICD10, k=rng.randint(1, 3)))],
                    "vitals": {"systolic": rng.randint(100, 170), "diastolic": rng.randint(60, 100),
                               "heart_rate": rng.randint(55, 110)},
                }) + "\n")
    return batch_dates


def _write_csv(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)


def main() -> None:
    ap = argparse.ArgumentParser(description="Generate synthetic landing files")
    ap.add_argument("--out", default="data/landing")
    ap.add_argument("--start", default="2025-01-01")
    ap.add_argument("--days", type=int, default=3)
    ap.add_argument("--members", type=int, default=300)
    ap.add_argument("--claims-per-day", type=int, default=400)
    ap.add_argument("--seed", type=int, default=42)
    a = ap.parse_args()
    dates = generate(Path(a.out), date.fromisoformat(a.start), a.days, a.members, a.claims_per_day, a.seed)
    print(f"generated {len(dates)} daily batches under {a.out}: {[d.isoformat() for d in dates]}")


if __name__ == "__main__":
    main()
