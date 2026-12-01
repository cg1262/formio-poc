"""Make synthetic field-visit submissions for the Form.io to Databricks demo.

All people, IDs and facilities are made up. Nothing here comes from a real program.

Three commands:

  files   Write Form.io-shaped submissions straight to .jsonl files, with visit
          dates spread over past months. Use it to seed history before filming,
          or to rehearse the pipeline without touching Form.io.

  api     POST new submissions to your Form.io form through the API, the same
          way a device would. Visit dates are recent, so these are "today's" visits.

  reject  POST one record that breaks the form's own rules (age 200, bad worker
          ID) and print what Form.io sends back. This is the on-camera moment
          where bad field values never get past the form.

Both files and api mix in the problems the pipeline is built to catch, at rates
you can change:
  closed facility      a visit logged against Old Market Clinic after it closed
  stale sync           the submission reached the server weeks after the visit
  weight for age       a weight that is not plausible for the age entered
  duplicate            the same visit synced twice from a device (new _id)
  correction (files)   a later edit of the same _id that fixes a bad weight
"""

from __future__ import annotations

import argparse
import json
import os
import random
import secrets
import sys
import time
from datetime import date, datetime, timedelta, timezone
from urllib.error import HTTPError
from urllib.request import Request, urlopen

FACILITIES = ["F-0101", "F-0102", "F-0103", "F-0104", "F-0105", "F-0106", "F-0107", "F-0108"]
CLOSED_FACILITY = "F-0107"
CLOSED_ON = date(2026, 10, 1)
# Rough centre points for made-up facilities, used only to scatter GPS points.
CENTRES = {f: (-1.0 - i * 0.07, 30.0 + i * 0.05) for i, f in enumerate(FACILITIES)}
VISIT_TYPES = ["home_visit", "outreach", "facility_followup"]


def iso(ts: datetime) -> str:
    return ts.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def object_id() -> str:
    """24 hex characters, the same shape as a Form.io (MongoDB) _id."""
    return secrets.token_hex(12)


class Population:
    """A fixed set of health workers and clients so visits repeat realistically."""

    def __init__(self, rng: random.Random, workers: int = 30, clients: int = 1500):
        self.rng = rng
        open_facilities = [f for f in FACILITIES if f != CLOSED_FACILITY]
        self.workers = []
        for i in range(workers):
            facility = FACILITIES[i % len(FACILITIES)]
            self.workers.append({"chwId": f"CHW-{1001 + i}", "facility": facility})
        self.open_facilities = open_facilities
        self.clients = []
        for i in range(clients):
            roll = rng.random()
            age = rng.randint(0, 4) if roll < 0.2 else rng.randint(5, 14) if roll < 0.35 else rng.randint(15, 70)
            self.clients.append(
                {
                    "clientId": f"C-{100000 + i:06d}",
                    "clientSex": rng.choice(["female", "female", "male"]),
                    "clientAgeYears": age,
                    "onArt": age >= 15 and rng.random() < 0.25,
                }
            )


def plausible_weight(rng: random.Random, age: int) -> float:
    if age < 5:
        w = 3.3 + age * 2.4 + rng.gauss(0, 1.2)
    elif age < 15:
        w = 16 + (age - 5) * 3.2 + rng.gauss(0, 3)
    else:
        w = rng.gauss(64, 11)
    return round(max(w, 2.5), 1)


def visit_data(rng: random.Random, pop: Population, visit_day: date, issues: dict) -> tuple[dict, list[str]]:
    """Build one form's `data` block. Returns the data and the problems planted in it."""
    planted = []
    worker = rng.choice(pop.workers)
    facility = worker["facility"]
    if facility == CLOSED_FACILITY and visit_day >= CLOSED_ON:
        # Most workers moved on when the clinic closed; a few still pick it from the list.
        facility = rng.choice(pop.open_facilities)
    if visit_day >= CLOSED_ON and rng.random() < issues["closed"]:
        facility = CLOSED_FACILITY
        planted.append("closed_facility")

    client = rng.choice(pop.clients)
    age = client["clientAgeYears"]
    weight = plausible_weight(rng, age)
    if rng.random() < issues["weight"]:
        # A child entered with an adult weight, or the reverse.
        weight = round(rng.uniform(45, 80), 1) if age < 15 else round(rng.uniform(6, 14), 1)
        planted.append("implausible_weight_for_age")

    hiv_test = age >= 15 and rng.random() < 0.4 or age < 15 and rng.random() < 0.08
    lat0, lon0 = CENTRES[facility]
    data = {
        "visitDate": f"{visit_day.isoformat()}T00:00:00.000Z",
        "facilityCode": facility,
        "visitType": rng.choices(VISIT_TYPES, weights=[6, 3, 2])[0],
        "chwId": worker["chwId"],
        "clientId": client["clientId"],
        "clientSex": client["clientSex"],
        "clientAgeYears": age,
        "weightKg": weight,
        "hivTestDone": hiv_test,
        "onArt": client["onArt"],
        "latitude": round(lat0 + rng.gauss(0, 0.02), 6),
        "longitude": round(lon0 + rng.gauss(0, 0.02), 6),
        "notes": "",
    }
    if hiv_test:
        data["hivTestResult"] = rng.choices(["negative", "positive", "inconclusive"], weights=[93, 6, 1])[0]
    if client["onArt"]:
        suppressed = rng.random() < 0.86
        data["viralLoadCopies"] = int(rng.uniform(20, 900)) if suppressed else int(rng.uniform(1000, 250000))
    return data, planted


def as_submission(data: dict, created: datetime, form_id: str, project_id: str, online: bool) -> dict:
    return {
        "_id": object_id(),
        "owner": None,
        "roles": [],
        "_vid": 0,
        "_fvid": 0,
        "state": "submitted",
        "data": data,
        "access": [],
        "externalIds": [],
        "form": form_id,
        "project": project_id,
        "metadata": {"timezone": "UTC", "offset": 0, "onLine": online, "syntheticSource": "generate_submissions.py"},
        "created": iso(created),
        "modified": iso(created),
    }


def cmd_files(args) -> None:
    rng = random.Random(args.seed)
    pop = Population(rng)
    form_id, project_id = object_id(), object_id()
    end = date.fromisoformat(args.end) if args.end else date.today()
    start = end - timedelta(days=args.days)
    issues = {"closed": args.closed_rate, "weight": args.weight_rate}
    os.makedirs(args.out, exist_ok=True)
    path = os.path.join(args.out, f"formio_fieldvisit_history_{start}_{end}.jsonl")
    counts = {"records": 0, "closed_facility": 0, "implausible_weight_for_age": 0, "stale_sync": 0, "duplicate": 0, "correction": 0}

    with open(path, "w", encoding="utf-8") as out:
        for _ in range(args.count):
            visit_day = start + timedelta(days=rng.randint(0, args.days))
            data, planted = visit_data(rng, pop, visit_day, issues)
            visit_ts = datetime.combine(visit_day, datetime.min.time(), tzinfo=timezone.utc) + timedelta(hours=rng.uniform(8, 16))
            if rng.random() < args.stale_rate:
                lag = timedelta(days=rng.uniform(15, 40))
                planted.append("stale_sync")
            else:
                lag = timedelta(hours=rng.uniform(0.1, 48))
            created = min(visit_ts + lag, datetime.now(timezone.utc))
            sub = as_submission(data, created, form_id, project_id, online=lag < timedelta(hours=1))
            out.write(json.dumps(sub) + "\n")
            counts["records"] += 1
            for p in planted:
                counts[p] += 1

            if rng.random() < args.duplicate_rate:
                dup = json.loads(json.dumps(sub))
                dup["_id"] = object_id()
                dup_ts = created + timedelta(minutes=rng.uniform(2, 180))
                dup["created"] = dup["modified"] = iso(dup_ts)
                out.write(json.dumps(dup) + "\n")
                counts["duplicate"] += 1

            if "implausible_weight_for_age" in planted and rng.random() < args.correction_rate:
                fixed = json.loads(json.dumps(sub))
                fixed["data"]["weightKg"] = plausible_weight(rng, data["clientAgeYears"])
                fixed["_vid"] = 1
                fixed["modified"] = iso(min(created + timedelta(days=rng.uniform(1, 5)), datetime.now(timezone.utc)))
                out.write(json.dumps(fixed) + "\n")
                counts["correction"] += 1

    print(f"Wrote {path}")
    print(json.dumps(counts, indent=2))


def post_json(url: str, token: str, body: dict):
    req = Request(
        url,
        data=json.dumps(body).encode("utf-8"),
        method="POST",
        headers={"x-token": token, "Content-Type": "application/json", "Accept": "application/json"},
    )
    try:
        with urlopen(req, timeout=60) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8") or "{}")
    except HTTPError as err:
        text = err.read().decode("utf-8", "replace")
        try:
            return err.code, json.loads(text)
        except ValueError:
            return err.code, {"raw": text[:500]}


def api_key() -> str:
    key = os.environ.get("FORMIO_API_KEY")
    if not key:
        sys.exit("Set FORMIO_API_KEY to your Form.io project API key first.")
    return key


def cmd_api(args) -> None:
    rng = random.Random(args.seed)
    pop = Population(rng)
    token = api_key()
    url = f"{args.project_url.rstrip('/')}/{args.form_path}/submission"
    issues = {"closed": args.closed_rate, "weight": args.weight_rate}
    today = date.today()
    sent, failed = 0, 0
    tally = {"closed_facility": 0, "implausible_weight_for_age": 0, "stale_sync": 0, "duplicate": 0}
    for _ in range(args.count):
        if rng.random() < args.stale_rate:
            visit_day = today - timedelta(days=rng.randint(15, 40))
            planted_extra = ["stale_sync"]
        else:
            visit_day = today - timedelta(days=rng.randint(0, 2))
            planted_extra = []
        data, planted = visit_data(rng, pop, visit_day, issues)
        planted += planted_extra
        copies = 2 if rng.random() < args.duplicate_rate else 1
        for n in range(copies):
            status, body = post_json(url, token, {"data": data})
            if 200 <= status < 300:
                sent += 1
            else:
                failed += 1
                print(f"Form.io rejected a record ({status}): {json.dumps(body)[:300]}")
            if n == 1:
                tally["duplicate"] += 1
            time.sleep(args.delay)
        for p in planted:
            tally[p] += 1
    print(f"Posted {sent} submissions to {url} ({failed} rejected).")
    print(json.dumps(tally, indent=2))


def cmd_reject(args) -> None:
    token = api_key()
    url = f"{args.project_url.rstrip('/')}/{args.form_path}/submission"
    bad = {
        "visitDate": f"{date.today().isoformat()}T00:00:00.000Z",
        "facilityCode": "F-0101",
        "visitType": "home_visit",
        "chwId": "chw12",
        "clientId": "C-100001",
        "clientSex": "female",
        "clientAgeYears": 200,
        "weightKg": 61.5,
    }
    status, body = post_json(url, token, {"data": bad})
    print(f"HTTP {status}")
    details = body.get("details") if isinstance(body, dict) else None
    if details:
        for d in details:
            print(f"  {'.'.join(str(x) for x in d.get('path', [])) or '?'}: {d.get('message')}")
    else:
        print(json.dumps(body, indent=2)[:1500])


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="command", required=True)

    def add_issue_rates(sp):
        sp.add_argument("--closed-rate", type=float, default=0.04)
        sp.add_argument("--weight-rate", type=float, default=0.03)
        sp.add_argument("--stale-rate", type=float, default=0.05)
        sp.add_argument("--duplicate-rate", type=float, default=0.03)
        sp.add_argument("--seed", type=int, default=7)

    f = sub.add_parser("files", help="write history to .jsonl files")
    f.add_argument("--out", required=True)
    f.add_argument("--count", type=int, default=3000)
    f.add_argument("--days", type=int, default=180)
    f.add_argument("--end", help="last visit date, YYYY-MM-DD (default today)")
    f.add_argument("--correction-rate", type=float, default=0.4)
    add_issue_rates(f)
    f.set_defaults(func=cmd_files)

    a = sub.add_parser("api", help="POST new submissions to Form.io")
    a.add_argument("--project-url", required=True)
    a.add_argument("--form-path", default="fieldvisit")
    a.add_argument("--count", type=int, default=25)
    a.add_argument("--delay", type=float, default=0.2, help="seconds between posts")
    add_issue_rates(a)
    a.set_defaults(func=cmd_api, seed=None)  # fresh records on every run

    r = sub.add_parser("reject", help="POST one invalid record and show Form.io's answer")
    r.add_argument("--project-url", required=True)
    r.add_argument("--form-path", default="fieldvisit")
    r.set_defaults(func=cmd_reject)

    args = p.parse_args(argv)
    args.func(args)


if __name__ == "__main__":
    main()
