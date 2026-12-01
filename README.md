# Form.io to Databricks: field data proof of concept

A community health program collects field visits on a Form.io form, often offline.
This repo moves those submissions into Databricks and turns them into data a
program team can trust: raw in bronze, checked in silver, reported in gold.

Everything here uses made-up data. No real program, person or facility is in it.

## What each layer does

| Layer | Table | What it holds |
|---|---|---|
| Form.io | `fieldvisit` form | Field-level rules: required fields, ranges, ID patterns, conditional questions. Bad values never get saved. |
| Bronze | `bronze_<env>.formio.field_visit_submission` | Every record as the API returned it, in one VARIANT column. New form fields land here with no schema change. |
| Bronze | `bronze_<env>.formio.form_definition` | A snapshot of the form's fields each time they change. |
| Silver | `silver_<env>.community_health.visit` | Latest clean version of each submission, typed and renamed. |
| Silver | `silver_<env>.community_health.visit_quarantine` | Submissions that fail a check, with the reasons. Fix it in Form.io and it moves to `visit` on the next run. |
| Silver | `silver_<env>.community_health.visit_duplicate_candidate` | The same visit synced twice by an offline device. |
| Silver | `silver_<env>.community_health.form_field_change` | Fields added, removed or changed in the form since the last snapshot. |
| Silver | `silver_<env>.community_health.facility` | Facility reference list, including the one that closed. |
| Gold | `gold_<env>.community_health.agg_visit_facility_month` | Visits, HIV testing, viral load suppression and sync lag by facility and month. |
| Gold | `gold_<env>.community_health.agg_data_quality_facility` | Open data quality issues by facility and check. |

## Checks Databricks runs that the form can't

- **closed_facility:** the form's dropdown still lists a clinic that closed on 1 Oct. The reference table knows.
- **stale_sync:** the record reached the server more than 14 days after the visit.
- **implausible_weight_for_age:** each field is in range, but the pair doesn't make sense.
- **visit_after_submission:** the visit date is later than the day it was submitted.
- **possible_duplicate:** same client, day, facility and visit type under two submission IDs.
- **quarantine_under_10_percent:** a pipeline-level warning when too much data is held back.

## Layout

```
databricks.yml                     bundle, variables, dev target
resources/                         schemas + landing volume, pipeline, job
formio/field_visit_form.json       the form definition (import into Form.io)
src/ingest/pull_submissions.py     job task: pull new or changed submissions to the volume
src/ingest/contract_check.py       job task: snapshot the form and report field changes
src/pipeline/transformations/      Lakeflow Declarative Pipeline (SQL)
data/facilities.csv                facility reference data
self-hosted/                       docker compose for the Form.io Enterprise server + MongoDB
tools/create_form.py               create the form in your Form.io project
tools/generate_submissions.py      synthetic submissions: history files, live API posts, a rejection demo
tools/local_sync.py                self-hosted only: pull on your laptop, upload to the volume
sql/demo_queries.sql               queries for the video
tests/                             mock Form.io API and an end-to-end test of the scripts
RUN_GUIDE.md                       setup and filming order
```

## Ingest

Form.io can be a hosted project (`https://<project>.form.io`) or the self-hosted
Enterprise server on your laptop (`self-hosted/docker-compose.yml`). With a
hosted project, the Databricks job pulls straight from the API. With
self-hosted, Databricks serverless can't reach `localhost`, so
`tools/local_sync.py` runs the same two ingest scripts on your laptop and copies
the files into the landing volume. Everything from bronze onward is identical.

On a hosted project, a job runs every 15 minutes (shipped paused): snapshot the form, pull every
submission modified since the last run (minus a 10 minute overlap), then refresh
the pipeline. Pulling by `modified` time picks up edits and devices that sync
late. Duplicates from the overlap are expected; silver keeps one version per
submission `_id`.

## Quick start

See `RUN_GUIDE.md`. In short, for a hosted project:

```bash
export FORMIO_API_KEY=...                       # Form.io project API key
export P=https://<project>.form.io
python tools/create_form.py --project-url $P
databricks secrets create-scope formio
databricks secrets put-secret formio api_key
databricks bundle deploy -t dev --var="formio_project_url=$P"
databricks fs cp data/facilities.csv dbfs:/Volumes/bronze_dev/formio/landing/reference/facilities.csv
databricks bundle run -t dev formio_poc_ingest --var="formio_project_url=$P"
```

For self-hosted, start the server first (`self-hosted/`, see `RUN_GUIDE.md`
section 1a), set `P=http://localhost:3000/<project>`, skip the secret scope, and
replace the last line with:

```bash
python tools/local_sync.py --project-url $P --refresh
```

## Test the scripts locally

```bash
bash tests/run_local_test.sh
```

This runs every Python script against a small mock of the Form.io API. It does
not prove how a real Form.io project behaves; `RUN_GUIDE.md` has the checks to
run against the real thing first.
