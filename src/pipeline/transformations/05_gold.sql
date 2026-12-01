-- Gold: what a program manager actually looks at.

CREATE OR REFRESH MATERIALIZED VIEW ${gold_catalog}.${domain_schema}.agg_visit_facility_month
COMMENT 'Monthly field visit results by facility: volume, HIV testing, viral load suppression and how long data took to arrive.'
AS SELECT
  date_trunc('MONTH', v.visit_date)::date                 AS visit_month,
  v.facility_code,
  f.facility_name,
  f.district,
  count(*)                                                AS visit_count,
  count(DISTINCT v.client_id)                             AS client_count,
  count_if(v.is_hiv_test_done)                            AS hiv_test_count,
  count_if(v.hiv_test_result = 'positive')                AS hiv_positive_count,
  round(try_divide(count_if(v.hiv_test_result = 'positive'), count_if(v.is_hiv_test_done)), 4)
                                                          AS hiv_positivity_rate,
  count_if(v.is_on_art AND v.viral_load_copies IS NOT NULL) AS viral_load_result_count,
  count_if(v.is_on_art AND v.viral_load_copies < 1000)    AS viral_load_suppressed_count,
  round(try_divide(
    count_if(v.is_on_art AND v.viral_load_copies < 1000),
    count_if(v.is_on_art AND v.viral_load_copies IS NOT NULL)
  ), 4)                                                   AS viral_load_suppression_rate,
  percentile_approx(v.sync_lag_days, 0.5)                 AS median_sync_lag_days
FROM ${silver_catalog}.${domain_schema}.visit v
LEFT JOIN ${silver_catalog}.${domain_schema}.facility f
  ON v.facility_code = f.facility_code
GROUP BY ALL;

CREATE OR REFRESH MATERIALIZED VIEW ${gold_catalog}.${domain_schema}.agg_data_quality_facility
COMMENT 'Open data quality issues by facility and check, from quarantine and the duplicate check.'
AS
WITH issue AS (
  SELECT q.facility_code, i.dq_issue, q.visit_date
  FROM ${silver_catalog}.${domain_schema}.visit_quarantine q
  LATERAL VIEW explode(q.dq_issues) i AS dq_issue
  UNION ALL
  SELECT d.facility_code, 'possible_duplicate' AS dq_issue, d.visit_date
  FROM ${silver_catalog}.${domain_schema}.visit_duplicate_candidate d
)
SELECT
  i.facility_code,
  f.facility_name,
  f.district,
  i.dq_issue,
  count(*)          AS open_issue_count,
  min(i.visit_date) AS earliest_visit_date,
  max(i.visit_date) AS latest_visit_date
FROM issue i
LEFT JOIN ${silver_catalog}.${domain_schema}.facility f
  ON i.facility_code = f.facility_code
GROUP BY ALL;
