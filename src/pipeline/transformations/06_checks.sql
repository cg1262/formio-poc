-- A pipeline-level check. Expectations run per row, so a rate across the whole
-- dataset lives in a small private view. It warns (it does not stop the run)
-- when more than 10 percent of submissions are sitting in quarantine.

CREATE OR REFRESH PRIVATE MATERIALIZED VIEW check_quarantine_rate (
  CONSTRAINT quarantine_under_10_percent EXPECT (quarantine_rate < 0.10)
)
AS
WITH counts AS (
  SELECT
    (SELECT count(*) FROM ${silver_catalog}.${domain_schema}.visit)            AS clean_count,
    (SELECT count(*) FROM ${silver_catalog}.${domain_schema}.visit_quarantine) AS quarantine_count
)
SELECT
  clean_count,
  quarantine_count,
  try_divide(quarantine_count, clean_count + quarantine_count) AS quarantine_rate
FROM counts;
