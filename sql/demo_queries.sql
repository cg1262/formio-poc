-- Queries to run on camera in a SQL editor or notebook. Swap _dev for your env.

-- 1. Bronze keeps the raw record. Show a new field the pipeline was never told about.
SELECT payload:_id::string AS submission_id,
       payload:data.referralMade AS referral_made,
       payload:data
FROM bronze_dev.formio.field_visit_submission
ORDER BY __ingested_at DESC
LIMIT 10;

-- 2. The form changed. What changed?
SELECT * FROM silver_dev.community_health.form_field_change;

-- 3. Clean visits.
SELECT visit_date, facility_code, visit_type, client_age_years, weight_kg,
       is_hiv_test_done, hiv_test_result, sync_lag_days
FROM silver_dev.community_health.visit
ORDER BY submitted_ts DESC
LIMIT 20;

-- 4. Quarantine, and why each record is there.
SELECT visit_id, visit_date, facility_code, client_age_years, weight_kg,
       sync_lag_days, dq_issues
FROM silver_dev.community_health.visit_quarantine
ORDER BY submitted_ts DESC;

-- 5. Same visit, synced twice.
SELECT * FROM silver_dev.community_health.visit_duplicate_candidate
ORDER BY last_submitted_ts DESC;

-- 6. What the program manager sees.
SELECT visit_month, district, facility_name, visit_count, hiv_test_count,
       hiv_positivity_rate, viral_load_suppression_rate, median_sync_lag_days
FROM gold_dev.community_health.agg_visit_facility_month
ORDER BY visit_month DESC, district, facility_name;

-- 7. Where data quality needs attention.
SELECT facility_name, dq_issue, open_issue_count
FROM gold_dev.community_health.agg_data_quality_facility
ORDER BY open_issue_count DESC;

-- 8. Follow one record from quarantine to silver after fixing it in Form.io.
--    Paste the submission _id you fixed.
SELECT 'quarantine' AS layer, visit_id, weight_kg, dq_issues FROM silver_dev.community_health.visit_quarantine WHERE visit_id = :visit_id
UNION ALL
SELECT 'silver', visit_id, weight_kg, NULL FROM silver_dev.community_health.visit WHERE visit_id = :visit_id;
