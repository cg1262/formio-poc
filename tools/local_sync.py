"""Pull from a Form.io server on this machine and land the files in Databricks.

Databricks serverless compute can't reach http://localhost:3000, so when Form.io
runs on your laptop the ingest runs here instead of in the Databricks job:

  1. contract_check.py and pull_submissions.py run locally, writing to ./landing
     (same folder layout as the volume: forms/, submissions/, _state/).
  2. Every new file in landing/forms and landing/submissions is copied to the
     landing volume with the Databricks CLI. The watermark stays on this machine.
  3. With --refresh, the pipeline is refreshed through the bundle.

The Databricks pipeline itself is unchanged: it reads the same volume either way.
With a hosted Form.io project (https://<name>.form.io) you don't need this
script; the formio_poc_ingest job pulls straight from Form.io.

  export FORMIO_API_KEY=...            # project API key
  python tools/local_sync.py --project-url http://localhost:3000/<project> --refresh

Needs the Databricks CLI on PATH, logged in to your workspace.
"""

from __future__ import annotations

import argparse
import os
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)


def run(cmd: list[str]) -> None:
    print("$ " + " ".join(cmd))
    subprocess.run(cmd, check=True, cwd=ROOT)


def main(argv=None) -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--project-url", required=True, help="e.g. http://localhost:3000/fieldops")
    p.add_argument("--form-path", default="fieldvisit")
    p.add_argument("--local-landing", default=os.path.join(ROOT, "landing"))
    p.add_argument("--env", default="dev", help="bundle target and catalog suffix")
    p.add_argument("--volume", default=None, help="defaults to /Volumes/bronze_<env>/formio/landing")
    p.add_argument("--refresh", action="store_true", help="refresh the pipeline after uploading")
    p.add_argument("--full", action="store_true", help="ignore the watermark and pull everything")
    p.add_argument("--profile", default=None, help="Databricks CLI profile")
    args = p.parse_args(argv)

    if not os.environ.get("FORMIO_API_KEY"):
        sys.exit("Set FORMIO_API_KEY to your Form.io project API key first.")
    volume = args.volume or f"/Volumes/bronze_{args.env}/formio/landing"
    land = os.path.abspath(args.local_landing)
    common = ["--project-url", args.project_url, "--form-path", args.form_path, "--landing-root", land]
    cli = ["databricks"] + (["--profile", args.profile] if args.profile else [])

    # 1. Snapshot the form and pull new or changed submissions into ./landing
    run([sys.executable, os.path.join(ROOT, "src/ingest/contract_check.py")] + common)
    run([sys.executable, os.path.join(ROOT, "src/ingest/pull_submissions.py")] + common + (["--full"] if args.full else []))

    # 2. Copy files the volume doesn't have yet. File names are unique per run, so
    #    a local list of what was uploaded is enough to skip repeats.
    sent_log = os.path.join(land, "_state", "uploaded.txt")
    sent = set(open(sent_log).read().split()) if os.path.exists(sent_log) else set()
    new = []
    for sub in ("forms", "submissions"):
        folder = os.path.join(land, sub)
        for name in sorted(os.listdir(folder)) if os.path.isdir(folder) else []:
            rel = f"{sub}/{name}"
            if rel not in sent:
                new.append(rel)
    for rel in new:
        run(cli + ["fs", "cp", os.path.join(land, rel), f"dbfs:{volume}/{rel}"])
        with open(sent_log, "a") as fh:
            fh.write(rel + "\n")
    print(f"Uploaded {len(new)} new file(s) to {volume}.")

    # 3. Refresh the pipeline (only the pipeline; the job's pull tasks are for hosted Form.io)
    if args.refresh:
        run(cli + ["bundle", "run", "-t", args.env, "formio_poc"])


if __name__ == "__main__":
    main()
