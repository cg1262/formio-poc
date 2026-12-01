-- Silver: typed, renamed, checked.
-- Form.io already enforced the field rules (required, ranges, patterns) before
-- a record was saved. These checks are the ones a single form cannot make:
-- reference data, timing across systems, and plausibility across fields.

CREATE TEMPORARY VIEW field_visit_checked AS
WITH parsed AS (
  SELECT
    payload:_id::string                                   AS visit_id,
    to_date(left(payload:data.visitDate::string, 10))     AS visit_date,
    payload:data.facilityCode::string                     AS facility_code,
    payload:data.visitType::string                        AS visit_type,
    payload:data.chwId::string                            AS chw_id,
    payload:data.clientId::string                         AS client_id,
    payload:data.clientSex::string                        AS client_sex,
    payload:data.clientAgeYears::int                      AS client_age_years,
    payload:data.weightKg::decimal(5, 1)                  AS weight_kg,
    coalesce(payload:data.hivTestDone::boolean, false)    AS is_hiv_test_done,
    payload:data.hivTestResult::string                    AS hiv_test_result,
    coalesce(payload:data.onArt::boolean, false)          AS is_on_art,
    payload:data.viralLoadCopies::bigint                  AS viral_load_copies,
    payload:data.latitude::decimal(9, 6)                  AS latitude,
    payload:data.longitude::decimal(9, 6)                 AS longitude,
    payload:created::timestamp                            AS submitted_ts,
    payload:modified::timestamp                           AS modified_ts,
    to_json(payload:data)                                 AS raw_data,
    __source_file,
    __ingested_at
  FROM STREAM(field_visit_submission)
  WHERE payload:_id IS NOT NULL
)
SELECT
  p.*,
  datediff(to_date(p.submitted_ts), p.visit_date) AS sync_lag_days,
  filter(
    array(
      CASE WHEN f.facility_code IS NULL THEN 'unknown_facility' END,
      CASE WHEN f.is_active = false AND p.visit_date >= f.closed_date THEN 'closed_facility' END,
      CASE WHEN datediff(to_date(p.submitted_ts), p.visit_date) > 14 THEN 'stale_sync' END,
      CASE WHEN p.visit_date > to_date(p.submitted_ts) THEN 'visit_after_submission' END,
      CASE
        WHEN p.client_age_years < 5  AND p.weight_kg NOT BETWEEN 2 AND 30   THEN 'implausible_weight_for_age'
        WHEN p.client_age_years BETWEEN 5 AND 14 AND p.weight_kg NOT BETWEEN 10 AND 90 THEN 'implausible_weight_for_age'
        WHEN p.client_age_years >= 15 AND p.weight_kg NOT BETWEEN 25 AND 250 THEN 'implausible_weight_for_age'
      END
    ),
    x -> x IS NOT NULL
  ) AS dq_issues
FROM parsed p
LEFT JOIN ${silver_catalog}.${domain_schema}.facility f
  ON p.facility_code = f.facility_code;

-- Clean visits: the latest version of each submission, only while it passes every check.
-- If a later edit breaks a rule, the visit leaves silver and shows up in quarantine.
CREATE OR REFRESH STREAMING TABLE ${silver_catalog}.${domain_schema}.visit
COMMENT 'One row per field visit, latest clean version of each Form.io submission.';

CREATE FLOW visit_flow AS AUTO CDC INTO ${silver_catalog}.${domain_schema}.visit
FROM STREAM(field_visit_checked)
KEYS (visit_id)
APPLY AS DELETE WHEN size(dq_issues) > 0
SEQUENCE BY STRUCT(modified_ts, __ingested_at)
COLUMNS * EXCEPT (raw_data, dq_issues)
STORED AS SCD TYPE 1;

-- Quarantine: submissions whose latest version fails a check, with the reasons.
-- Fix the record in Form.io and the next run moves it from here into silver.
CREATE OR REFRESH STREAMING TABLE ${silver_catalog}.${domain_schema}.visit_quarantine
COMMENT 'Field visits held back from silver, with the checks they failed. Clears itself when the submission is corrected.';

CREATE FLOW visit_quarantine_flow AS AUTO CDC INTO ${silver_catalog}.${domain_schema}.visit_quarantine
FROM STREAM(field_visit_checked)
KEYS (visit_id)
APPLY AS DELETE WHEN size(dq_issues) = 0
SEQUENCE BY STRUCT(modified_ts, __ingested_at)
STORED AS SCD TYPE 1;

-- Offline devices sometimes sync the same visit twice, each with a new _id.
-- No single record is wrong, so this check has to look across records.
CREATE OR REFRESH MATERIALIZED VIEW ${silver_catalog}.${domain_schema}.visit_duplicate_candidate
COMMENT 'Visits that look like the same visit submitted more than once (same client, day, facility and visit type).'
AS SELECT
  client_id,
  visit_date,
  facility_code,
  visit_type,
  count(*)                          AS submission_count,
  array_sort(collect_list(visit_id)) AS visit_ids,
  min(submitted_ts)                 AS first_submitted_ts,
  max(submitted_ts)                 AS last_submitted_ts
FROM ${silver_catalog}.${domain_schema}.visit
GROUP BY client_id, visit_date, facility_code, visit_type
HAVING count(*) > 1;
