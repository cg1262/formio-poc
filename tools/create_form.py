"""Create the field-visit form in your Form.io project from formio/field_visit_form.json.

Usage:
  export FORMIO_API_KEY=...            # project API key from Form.io
  python tools/create_form.py --project-url https://<project>.form.io   (or http://localhost:3000/<project>)

If a form with the same path already exists, it says so and changes nothing.
You can also paste the JSON into the form builder's JSON view instead.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

FORM_FILE = Path(__file__).resolve().parent.parent / "formio" / "field_visit_form.json"


def call(method: str, url: str, token: str, body=None):
    data = json.dumps(body).encode("utf-8") if body is not None else None
    req = Request(url, data=data, method=method,
                  headers={"x-token": token, "Content-Type": "application/json", "Accept": "application/json"})
    try:
        with urlopen(req, timeout=60) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8") or "{}")
    except HTTPError as err:
        return err.code, err.read().decode("utf-8", "replace")[:800]


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--project-url", required=True)
    args = p.parse_args(argv)
    token = os.environ.get("FORMIO_API_KEY") or sys.exit("Set FORMIO_API_KEY first.")
    form = json.loads(FORM_FILE.read_text(encoding="utf-8"))
    base = args.project_url.rstrip("/")

    status, existing = call("GET", f"{base}/{form['path']}", token)
    if status == 200:
        print(f"A form already exists at {base}/{form['path']} (id {existing.get('_id')}). Nothing changed.")
        return
    status, body = call("POST", f"{base}/form", token, form)
    if 200 <= status < 300:
        print(f"Created form '{body.get('title')}' at {base}/{body.get('path')} (id {body.get('_id')}).")
    else:
        sys.exit(f"Form.io returned {status}: {body}")


if __name__ == "__main__":
    main()
