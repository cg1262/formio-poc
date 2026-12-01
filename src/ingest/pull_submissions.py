"""Pull Form.io submissions into a landing folder as JSON Lines.

Runs as a Databricks job task (serverless, Python file task) or on a laptop.
It only uses the Python standard library, so there is nothing to install.

How it works
  1. Read the watermark: the newest `modified` time pulled last run.
  2. Ask Form.io for submissions modified after (watermark - overlap), oldest first,
     one page at a time.
  3. Write every record, untouched, to one new .jsonl file in the landing folder.
  4. Move the watermark forward only after the file is safely written.

Records can come back twice (the overlap window, an edited submission, an offline
device that syncs late). That is on purpose. Bronze keeps every copy and the
silver layer keeps the latest version of each submission by its `_id`.

The API key comes from a Databricks secret scope when one is available,
otherwise from the FORMIO_API_KEY environment variable.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen


def get_api_key(scope: str, key: str) -> str:
    """Secret scope first (on Databricks), then the environment (local runs)."""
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


def http_get_json(url: str, token: str, retries: int = 4):
    """GET with a few retries for rate limits and server hiccups."""
    req = Request(url, headers={"x-token": token, "Accept": "application/json"})
    for attempt in range(retries + 1):
        try:
            with urlopen(req, timeout=60) as resp:
                return json.loads(resp.read().decode("utf-8")), dict(resp.headers)
        except HTTPError as err:
            if err.code == 416:
                # Form.io answers 416 with an empty list when skip is past the last record.
                return [], dict(err.headers)
            if err.code in (429, 500, 502, 503, 504) and attempt < retries:
                time.sleep(2 ** attempt)
                continue
            body = err.read().decode("utf-8", errors="replace")[:500]
            sys.exit(f"Form.io returned {err.code} for {url}\n{body}")
        except URLError as err:
            if attempt < retries:
                time.sleep(2 ** attempt)
                continue
            sys.exit(f"Could not reach Form.io at {url}: {err.reason}")
    raise RuntimeError("unreachable")


def parse_ts(value: str) -> datetime:
    """Form.io timestamps look like 2026-11-20T09:15:02.123Z."""
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def iso(ts: datetime) -> str:
    return ts.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def read_state(path: str) -> dict:
    if os.path.exists(path):
        with open(path, encoding="utf-8") as fh:
            return json.load(fh)
    return {}


def write_state(path: str, state: dict) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = f"{path}.tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(state, fh, indent=2)
    shutil.move(tmp, path)


def pull(args) -> int:
    token = get_api_key(args.secret_scope, args.secret_key)
    base = args.project_url.rstrip("/")
    state_file = os.path.join(args.landing_root, "_state", f"watermark_{args.form_path}.json")
    out_dir = os.path.join(args.landing_root, "submissions")
    staging_dir = os.path.join(args.landing_root, "_staging")
    os.makedirs(out_dir, exist_ok=True)
    os.makedirs(staging_dir, exist_ok=True)

    state = {} if args.full else read_state(state_file)
    since = None
    if state.get("last_modified"):
        since = iso(parse_ts(state["last_modified"]) - timedelta(minutes=args.overlap_minutes))

    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "_" + uuid.uuid4().hex[:6]
    staged = os.path.join(staging_dir, f"formio_{args.form_path}_{run_id}.jsonl")

    pulled = 0
    newest = state.get("last_modified")
    skip = 0
    with open(staged, "w", encoding="utf-8") as out:
        while True:
            # _id breaks ties so pages stay stable when records share a timestamp.
            params = {"limit": args.page_size, "skip": skip, "sort": "modified,_id"}
            if since:
                params["modified__gt"] = since
            url = f"{base}/{args.form_path}/submission?{urlencode(params)}"
            page, _headers = http_get_json(url, token)
            if not isinstance(page, list):
                sys.exit(f"Expected a list of submissions from {url}, got: {str(page)[:300]}")
            for record in page:
                out.write(json.dumps(record, separators=(",", ":")) + "\n")
                modified = record.get("modified")
                if modified and (newest is None or parse_ts(modified) > parse_ts(newest)):
                    newest = modified
            pulled += len(page)
            if len(page) < args.page_size:
                break
            skip += args.page_size
            if args.max_records and pulled >= args.max_records:
                break

    if pulled == 0:
        os.remove(staged)
        print(f"No new or changed submissions since {since or 'the beginning'}.")
        return 0

    final = os.path.join(out_dir, os.path.basename(staged))
    shutil.move(staged, final)
    write_state(
        state_file,
        {
            "form_path": args.form_path,
            "last_modified": newest,
            "last_run_at": iso(datetime.now(timezone.utc)),
            "last_file": final,
            "last_count": pulled,
        },
    )
    print(f"Pulled {pulled} submissions into {final}. Watermark is now {newest}.")
    return pulled


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--project-url", required=True, help="e.g. https://<project>.form.io or http://localhost:3000/<project>")
    p.add_argument("--form-path", default="fieldvisit")
    p.add_argument("--landing-root", required=True, help="e.g. /Volumes/bronze_dev/formio/landing")
    p.add_argument("--secret-scope", default="formio")
    p.add_argument("--secret-key", default="api_key")
    p.add_argument("--page-size", type=int, default=100)
    p.add_argument("--overlap-minutes", type=int, default=10)
    p.add_argument("--max-records", type=int, default=0, help="0 means no cap")
    p.add_argument("--full", action="store_true", help="ignore the watermark and pull everything")
    args = p.parse_args(argv)
    pull(args)


if __name__ == "__main__":
    main()
