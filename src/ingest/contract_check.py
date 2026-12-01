"""Snapshot the Form.io form definition and report field changes.

The form's JSON is the contract between the people who build the form and the
people who build the pipeline. This task reads the current form, flattens it to
a list of input fields (key, type, label, required), and compares that list to
the last snapshot it saved.

  * No change: nothing is written.
  * Any change: a new snapshot file lands in <landing-root>/forms/, the pipeline
    picks it up, and silver.form_field_change shows what was added, removed or
    changed type.
  * A field listed in --required-keys is missing: the task fails (only with
    --fail-on-missing), so the pipeline never runs against a form that no longer
    has a field silver depends on.

Standard library only. The API key comes from a Databricks secret scope when one
is available, otherwise from the FORMIO_API_KEY environment variable.
"""

from __future__ import annotations

import argparse
import glob
import json
import os
import sys
from datetime import datetime, timezone
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

DEFAULT_REQUIRED_KEYS = (
    "visitDate,facilityCode,visitType,chwId,clientId,clientSex,clientAgeYears,"
    "weightKg,hivTestDone,hivTestResult,onArt,viralLoadCopies"
)


def get_api_key(scope: str, key: str) -> str:
    try:
        from databricks.sdk.runtime import dbutils  # type: ignore

        return dbutils.secrets.get(scope=scope, key=key)
    except Exception:
        pass
    value = os.environ.get("FORMIO_API_KEY")
    if not value:
        sys.exit(
            f"No API key found. Add it to secret scope '{scope}' as '{key}', "
            "or set FORMIO_API_KEY for a local run."
        )
    return value


def fetch_form(base: str, form_path: str, token: str) -> dict:
    url = f"{base.rstrip('/')}/{form_path}"
    req = Request(url, headers={"x-token": token, "Accept": "application/json"})
    try:
        with urlopen(req, timeout=60) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except HTTPError as err:
        sys.exit(f"Form.io returned {err.code} for {url}\n{err.read().decode('utf-8', 'replace')[:500]}")
    except URLError as err:
        sys.exit(f"Could not reach Form.io at {url}: {err.reason}")


def flatten(components, parents=()):
    """Walk panels, columns, tables and other layout components down to the inputs."""
    for comp in components or []:
        ctype = comp.get("type")
        key = comp.get("key")
        if comp.get("input") and ctype != "button" and key:
            yield {
                "key": key,
                "type": ctype,
                "label": comp.get("label"),
                "required": bool((comp.get("validate") or {}).get("required", False)),
                "parent": "/".join(parents) or None,
            }
        child_parents = parents + ((key,) if key else ())
        if comp.get("components"):
            yield from flatten(comp["components"], child_parents)
        for col in comp.get("columns") or []:
            yield from flatten(col.get("components"), child_parents)
        for row in comp.get("rows") or []:
            if isinstance(row, list):
                for cell in row:
                    yield from flatten((cell or {}).get("components"), child_parents)


def latest_snapshot(forms_dir: str, form_path: str):
    files = sorted(glob.glob(os.path.join(forms_dir, f"form_{form_path}_*.json")))
    if not files:
        return None
    with open(files[-1], encoding="utf-8") as fh:
        return json.load(fh)


def diff(previous, current):
    prev = {f["key"]: f for f in (previous or {}).get("fields", [])}
    curr = {f["key"]: f for f in current["fields"]}
    changes = []
    for key in sorted(curr.keys() - prev.keys()):
        changes.append(("added", key, None, curr[key]["type"]))
    for key in sorted(prev.keys() - curr.keys()):
        changes.append(("removed", key, prev[key]["type"], None))
    for key in sorted(curr.keys() & prev.keys()):
        if curr[key]["type"] != prev[key]["type"]:
            changes.append(("type_changed", key, prev[key]["type"], curr[key]["type"]))
        elif curr[key]["required"] != prev[key]["required"]:
            changes.append(("required_changed", key, prev[key]["type"], curr[key]["type"]))
    return changes


def run(args) -> int:
    token = get_api_key(args.secret_scope, args.secret_key)
    form = fetch_form(args.project_url, args.form_path, token)
    now = datetime.now(timezone.utc)
    snapshot = {
        "form_path": args.form_path,
        "form_id": form.get("_id"),
        "form_title": form.get("title"),
        "form_modified": form.get("modified"),
        "captured_at": now.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z",
        "fields": list(flatten(form.get("components"))),
    }

    forms_dir = os.path.join(args.landing_root, "forms")
    os.makedirs(forms_dir, exist_ok=True)
    previous = latest_snapshot(forms_dir, args.form_path)
    changes = diff(previous, snapshot) if previous else []

    if previous is None or changes:
        name = f"form_{args.form_path}_{now.strftime('%Y%m%dT%H%M%S%fZ')}.json"
        with open(os.path.join(forms_dir, name), "w", encoding="utf-8") as fh:
            json.dump(snapshot, fh, indent=2)
        print(f"Saved form snapshot {name} with {len(snapshot['fields'])} input fields.")
    if previous is None:
        print("First snapshot, nothing to compare against yet.")
    elif not changes:
        print("Form fields unchanged since the last snapshot.")
    else:
        print("Form fields changed since the last snapshot:")
        for change, key, before, after in changes:
            print(f"  {change:16} {key:20} {before or '-'} -> {after or '-'}")

    required = [k.strip() for k in args.required_keys.split(",") if k.strip()]
    have = {f["key"] for f in snapshot["fields"]}
    missing = [k for k in required if k not in have]
    if missing:
        msg = f"Fields the silver layer reads are missing from the form: {', '.join(missing)}"
        if args.fail_on_missing:
            sys.exit(msg)
        print(f"WARNING: {msg}")
    return len(changes)


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--project-url", required=True)
    p.add_argument("--form-path", default="fieldvisit")
    p.add_argument("--landing-root", required=True)
    p.add_argument("--secret-scope", default="formio")
    p.add_argument("--secret-key", default="api_key")
    p.add_argument("--required-keys", default=DEFAULT_REQUIRED_KEYS)
    p.add_argument("--fail-on-missing", action="store_true")
    args = p.parse_args(argv)
    run(args)


if __name__ == "__main__":
    main()
