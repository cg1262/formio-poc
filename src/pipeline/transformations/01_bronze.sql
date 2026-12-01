-- Bronze: Form.io records exactly as the API returned them.
-- The pipeline's default catalog and schema are bronze_<env>.formio.
-- One VARIANT column holds the whole record, so a new field added in the form
-- builder lands here with no schema change and nothing breaks.

CREATE OR REFRESH STREAMING TABLE field_visit_submission
COMMENT 'Raw Form.io field visit submissions, one row per pulled record. Re-pulls, edits and offline re-syncs land as extra rows; silver keeps the latest per submission.'
AS SELECT
  payload,
  _metadata.file_path AS __source_file,
  current_timestamp() AS __ingested_at
FROM STREAM read_files(
  '${landing_root}/submissions/',
  format => 'json',
  singleVariantColumn => 'payload'
);

CREATE OR REFRESH STREAMING TABLE form_definition
COMMENT 'Snapshots of the Form.io form definition, written by the contract check task whenever the form fields change.'
AS SELECT
  payload,
  _metadata.file_path AS __source_file,
  current_timestamp() AS __ingested_at
FROM STREAM read_files(
  '${landing_root}/forms/',
  format => 'json',
  multiLine => true,
  singleVariantColumn => 'payload'
);
