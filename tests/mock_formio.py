"""A tiny stand-in for the Form.io API, for testing the scripts without an account.

It covers only what the demo scripts call:
  GET  /<form>                      form definition
  POST /form                        create a form
  GET  /<form>/submission           list, with limit, skip, sort and modified__gt
  POST /<form>/submission           create, with required / pattern / min / max checks
  POST /_test/add_field             add a 'referralMade' checkbox to the form

It is not Form.io. Real behaviour (paging limits, filter syntax, validation
messages) must still be checked against a real project; see RUN_GUIDE.md.

Run: python tests/mock_formio.py --port 8765 --token testkey
"""

from __future__ import annotations

import argparse
import json
import re
import secrets
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

FORM_FILE = Path(__file__).resolve().parent.parent / "formio" / "field_visit_form.json"


def now_iso():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


class State:
    forms: dict = {}
    submissions: dict = {}  # form path -> list


def inputs(components):
    for c in components or []:
        if c.get("input") and c.get("type") != "button":
            yield c
        yield from inputs(c.get("components"))


def validate(form, data):
    errors = []
    for c in inputs(form["components"]):
        key, rules = c["key"], c.get("validate") or {}
        cond = c.get("conditional") or {}
        if cond.get("when") and str(data.get(cond["when"])).lower() != str(cond.get("eq")).lower():
            data.pop(key, None)  # hidden fields are cleared, like clearOnHide
            continue
        value = data.get(key)
        if rules.get("required") and value in (None, ""):
            errors.append({"message": f"{c.get('label')} is required", "path": [key]})
            continue
        if value in (None, ""):
            continue
        if rules.get("pattern") and not re.fullmatch(rules["pattern"], str(value)):
            errors.append({"message": rules.get("customMessage") or f"{c.get('label')} does not match the pattern", "path": [key]})
        if c["type"] == "number":
            if "min" in rules and float(value) < rules["min"]:
                errors.append({"message": f"{c.get('label')} cannot be less than {rules['min']}.", "path": [key]})
            if "max" in rules and float(value) > rules["max"]:
                errors.append({"message": f"{c.get('label')} cannot be greater than {rules['max']}.", "path": [key]})
    return errors


class Handler(BaseHTTPRequestHandler):
    token = "testkey"

    def log_message(self, *args):
        pass

    def send(self, status, body, headers=None):
        raw = json.dumps(body).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        for k, v in (headers or {}).items():
            self.send_header(k, v)
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def authed(self):
        if self.headers.get("x-token") != self.token:
            self.send(401, "Unauthorized")
            return False
        return True

    def body(self):
        n = int(self.headers.get("Content-Length") or 0)
        return json.loads(self.rfile.read(n) or b"{}")

    def do_GET(self):
        if not self.authed():
            return
        url = urlparse(self.path)
        parts = [p for p in url.path.split("/") if p]
        if len(parts) == 1 and parts[0] in State.forms:
            return self.send(200, State.forms[parts[0]])
        if len(parts) == 2 and parts[1] == "submission" and parts[0] in State.forms:
            q = {k: v[0] for k, v in parse_qs(url.query).items()}
            rows = list(State.submissions.get(parts[0], []))
            if "modified__gt" in q:
                rows = [r for r in rows if r["modified"] > q["modified__gt"]]
            for part in reversed(q.get("sort", "-created").split(",")):
                field = part.lstrip("-")
                rows.sort(key=lambda r: r.get(field, ""), reverse=part.startswith("-"))
            skip, limit = int(q.get("skip", 0)), min(int(q.get("limit", 10)), 1000)
            if rows and skip >= len(rows):
                # Like Form.io: paging past the end is 416 with an empty list.
                return self.send(416, [], {"Content-Range": f"*/{len(rows)}"})
            page = rows[skip: skip + limit]
            end = skip + len(page) - 1 if page else skip
            return self.send(200, page, {"Content-Range": f"{skip}-{end}/{len(rows)}"})
        self.send(404, "Not found")

    def do_POST(self):
        if not self.authed():
            return
        parts = [p for p in urlparse(self.path).path.split("/") if p]
        if parts == ["form"]:
            form = self.body()
            form.update({"_id": secrets.token_hex(12), "created": now_iso(), "modified": now_iso()})
            State.forms[form["path"]] = form
            return self.send(201, form)
        if parts == ["_test", "add_field"]:
            form = next(iter(State.forms.values()))
            form["components"].insert(-1, {"type": "checkbox", "key": "referralMade", "label": "Referral made", "input": True})
            form["modified"] = now_iso()
            return self.send(200, {"ok": True})
        if len(parts) == 2 and parts[1] == "submission" and parts[0] in State.forms:
            payload = self.body()
            data = payload.get("data") or {}
            errors = validate(State.forms[parts[0]], data)
            if errors:
                return self.send(400, {"name": "ValidationError", "details": errors})
            ts = now_iso()
            sub = {"_id": secrets.token_hex(12), "owner": None, "roles": [], "_vid": 0, "_fvid": 0,
                   "state": "submitted", "data": data, "access": [], "externalIds": [],
                   "form": State.forms[parts[0]]["_id"], "project": "mockproject",
                   "metadata": {}, "created": ts, "modified": ts}
            State.submissions.setdefault(parts[0], []).append(sub)
            return self.send(201, sub)
        self.send(404, "Not found")


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--port", type=int, default=8765)
    p.add_argument("--token", default="testkey")
    a = p.parse_args()
    Handler.token = a.token
    ThreadingHTTPServer(("127.0.0.1", a.port), Handler).serve_forever()


if __name__ == "__main__":
    main()
