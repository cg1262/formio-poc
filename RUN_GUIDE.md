# Run guide for filming

Do sections 1 to 4 a day or more before recording. Section 5 is the morning of.
Swap `dev` for your environment.

## 1. Where Form.io runs

The demo works with either of these. Only the ingest step differs; the form,
the pipeline, the queries and the script stay the same.

| | Hosted project | Self-hosted on your laptop |
|---|---|---|
| Project URL (`$P` below) | `https://<project>.form.io` | `http://localhost:3000/<project>` |
| Who pulls submissions | The `formio_poc_ingest` job in Databricks | `tools/local_sync.py` on your laptop |
| Why | Databricks can reach the hosted API | Databricks serverless can't reach `localhost` |

Whichever you use, you need a **project API key** (project Settings, API Keys).
It goes in the `x-token` header and has admin rights on the project, so keep it
in a secret scope or an environment variable, never in the repo.

The license Form.io sent is a self-hosted (Enterprise) license with no offline
module, so the video simulates late syncs with the generator rather than showing
a tablet offline.

### 1a. Self-hosted setup (skip if you're on a hosted project)

You need Docker Desktop and an internet connection (the server checks the
license with Form.io when it starts).

```bash
cd self-hosted
cp .env.example .env      # then open .env and fill in all five values
docker compose up -d
docker compose logs -f formio   # wait until it says it's listening, then Ctrl+C
```

In `.env`: paste the license key from the license email into `LICENSE_KEY`, set
the admin email and password you want for the portal, and generate the two
secrets with `openssl rand -hex 32`. `.env` is gitignored. Don't paste the key
anywhere else.

**The license key.** There's nothing to register. Setting `LICENSE_KEY` is the
activation: when the server starts it pings Form.io's license server, which
records this install against your license (it covers one API server
environment). If the key is missing or wrong the container exits straight away.
As license owner you can see what's in use at portal.form.io under License
Management. Keep the same Docker volume between runs; `docker compose down -v`
deletes the database, and a fresh install can count as a new environment.

Then, in the browser:

1. Open http://localhost:3000 and log in with the admin email and password from `.env`.
2. Create a project. A short name like `fieldops` keeps the URL tidy.
3. In the project, open Settings, API Keys, and create a key. Copy it.
4. Note the project's API URL from its settings or overview page. On a
   self-hosted server it's usually `http://localhost:3000/<project>`.

To stop it after filming: `docker compose stop`. To start again: `docker compose start`.

## 2. Check the real Form.io API first (10 minutes)

The ingest was tested against a mock, not Form.io. These three calls confirm the behaviour it relies on.

```bash
export FORMIO_API_KEY=...        # project API key
export P=https://<project>.form.io      # or http://localhost:3000/<project>

# a) Create the form, then read it back
python tools/create_form.py --project-url $P
curl -s -H "x-token: $FORMIO_API_KEY" $P/fieldvisit | head -c 400; echo

# b) Post 5 records, then list them sorted by modified time, 2 at a time
python tools/generate_submissions.py api --project-url $P --count 5
curl -s -D - -H "x-token: $FORMIO_API_KEY" "$P/fieldvisit/submission?limit=2&skip=0&sort=modified" -o /dev/null | grep -i content-range

# c) The watermark filter: pick a modified time from the middle and check you only get newer ones
curl -s -H "x-token: $FORMIO_API_KEY" "$P/fieldvisit/submission?limit=100&sort=modified&modified__gt=2026-11-23T00:00:00.000Z" | python -c "import json,sys; r=json.load(sys.stdin); print(len(r), r[0]['modified'] if r else '')"

# d) The rejection moment
python tools/generate_submissions.py reject --project-url $P
```

What to look for: (b) returns a header like `Content-Range: 0-1/5` and 2 records; (c) only returns records modified after the time you gave; (d) prints HTTP 400 with the two field messages.

Form.io's open-source server code (which the Enterprise server is built on) supports all of this: `modified__gt` with a UTC timestamp ending in `Z`, `limit` and `skip` with no cap, `sort=modified,_id`, and a 416 with an empty list once `skip` passes the last record, which the puller treats as the end. The Enterprise layer itself is closed source, so (c) is still worth the 30 seconds. If it ignores the filter, tell me and I'll switch the puller to re-pull a trailing window instead.

One limit to know: deleted submissions never come back from the list endpoint, so a delete in Form.io doesn't remove the record from silver. The demo never deletes, so it doesn't come up on camera.

## 3. Databricks setup

You need a workspace with Unity Catalog and serverless, the CLI logged in, and the catalogs `bronze_dev`, `silver_dev` and `gold_dev` already created (per your naming standard). The bundle creates the schemas, the volume, the pipeline and the job.

```bash
# Hosted project only: the job reads the API key from this scope.
# Self-hosted: skip these two lines; the key stays in FORMIO_API_KEY on your laptop.
databricks secrets create-scope formio
databricks secrets put-secret formio api_key          # paste the Form.io API key

databricks bundle validate -t dev --var="formio_project_url=$P"
databricks bundle deploy   -t dev --var="formio_project_url=$P"

databricks fs cp data/facilities.csv dbfs:/Volumes/bronze_dev/formio/landing/reference/facilities.csv
```

## 4. Seed history and warm everything up

```bash
# 6 months of synthetic history, with late syncs, duplicates and corrections mixed in
python tools/generate_submissions.py files --out ./out --count 3000 --days 180
databricks fs cp ./out/formio_fieldvisit_history_*.jsonl dbfs:/Volumes/bronze_dev/formio/landing/submissions/

# first full run: form snapshot, pull what's in Form.io, build every table
# Hosted project:
databricks bundle run -t dev formio_poc_ingest --var="formio_project_url=$P"
# Self-hosted: pull on your laptop, upload to the volume, refresh the pipeline
python tools/local_sync.py --project-url $P --refresh
```

On self-hosted, `local_sync.py` does what the job's first two tasks do, on your
laptop: it snapshots the form and pulls new or changed submissions into
`./landing` (gitignored), copies any new files to the landing volume with the
Databricks CLI, then refreshes the pipeline. The pipeline can't tell the
difference. Leave the job's schedule paused; its pull tasks would fail trying to
reach `localhost`.

Why not a tunnel (ngrok, Cloudflare Tunnel) so the job can reach your laptop?
It would put an admin-capable Form.io API on the public internet for the length
of the shoot, and it's one more thing that can drop mid-take. Running the pull
locally needs nothing exposed.

Then, in the workspace:

- Open the pipeline graph and check every table is green. The first serverless run takes a few minutes to start.
- Run each query in `sql/demo_queries.sql` once so the editor tabs are ready.
- Build a small dashboard on `gold_dev.community_health.agg_visit_facility_month` (suppression by facility, visits by month, median sync lag) and one tile from `agg_data_quality_facility`.
- Create a Genie space on the two gold tables. Try the two questions from the script and keep the space if the SQL looks right.

## 5. Morning of recording

- [ ] Form.io builder open on the form, JSON view one click away.
- [ ] Terminal in the repo folder with `FORMIO_API_KEY` and `P` set. Commands ready: `reject`, then `api --count 25`.
- [ ] VS Code open on `databricks.yml`, `pull_submissions.py`, `01_bronze.sql`, `03_silver_visit.sql`, `05_gold.sql`.
- [ ] Self-hosted: `docker compose ps` shows formio and mongo up, and the portal loads at http://localhost:3000.
- [ ] Databricks tabs: the job (hosted) or a terminal ready with `local_sync.py --refresh` (self-hosted), the pipeline graph, the SQL editor with the demo queries, the dashboard, the Genie space.
- [ ] One weight for age record in quarantine picked out for the fix-it moment (query 4), its `visit_id` copied.
- [ ] Decide the new field for the live change: a checkbox, label "Referral made", key `referralMade`. Don't add it ahead of time.
- [ ] Notifications off, browser zoom at 125 percent, sample data only on screen.

## Resetting between takes

"Run the job" below means `databricks bundle run -t dev formio_poc_ingest` on a hosted project, or `python tools/local_sync.py --project-url $P --refresh` on self-hosted.

- To redo the "form changes live" moment: delete the `referralMade` field in the builder, run the job (the contract check records it as removed), then add it again on camera.
- To redo the fix-it moment: edit the same submission back to the bad weight, run the job, and it returns to quarantine.
- For a full reset: clear the watermark (`/Volumes/bronze_dev/formio/landing/_state/` on hosted, `./landing/_state/` on self-hosted), then run the pipeline with a full refresh.

## If Form.io should push instead of being pulled

Form.io's webhook action can POST each new submission to a URL. It's a good fit when you need records in seconds, not minutes. It needs a public endpoint you secure yourself (the webhook isn't signed, so use basic auth or a header token), and anything sent while that endpoint is down has to be retried by Form.io. For field data that syncs late anyway, the 15 minute pull is simpler and loses nothing, which is why the video uses it.
