-- Reference data the form does not know about.
-- The form's facility dropdown is a static list. This table knows which
-- facilities are still open, so silver can catch visits logged against a
-- clinic that has closed.

CREATE OR REFRESH MATERIALIZED VIEW ${silver_catalog}.${domain_schema}.facility
COMMENT 'Facility master list loaded from reference/facilities.csv in the landing volume.'
AS SELECT
  facility_code,
  facility_name,
  district,
  is_active,
  closed_date
FROM read_files(
  '${landing_root}/reference/facilities.csv',
  format => 'csv',
  header => true,
  schema => 'facility_code STRING, facility_name STRING, district STRING, is_active BOOLEAN, closed_date DATE'
);
