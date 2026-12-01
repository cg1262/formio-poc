-- What changed in the form since the snapshot before it.
-- Add a field in the Form.io builder, run the job, and it shows up here as 'added'.

CREATE OR REFRESH MATERIALIZED VIEW ${silver_catalog}.${domain_schema}.form_field_change
COMMENT 'Fields added, removed or changed between the two most recent form definition snapshots.'
AS
WITH snapshot AS (
  SELECT
    payload:form_path::string      AS form_path,
    payload:captured_at::timestamp AS captured_ts,
    payload:fields                 AS fields,
    dense_rank() OVER (
      PARTITION BY payload:form_path::string
      ORDER BY payload:captured_at::timestamp DESC
    ) AS snapshot_rank
  FROM form_definition
),
field AS (
  SELECT
    s.form_path,
    s.snapshot_rank,
    s.captured_ts,
    f.value:key::string       AS field_key,
    f.value:type::string      AS field_type,
    f.value:label::string     AS field_label,
    f.value:required::boolean AS is_required
  FROM snapshot s,
  LATERAL variant_explode(s.fields) AS f
  WHERE s.snapshot_rank <= 2
),
cur AS (SELECT * FROM field WHERE snapshot_rank = 1),
prev AS (SELECT * FROM field WHERE snapshot_rank = 2)
SELECT
  coalesce(cur.form_path, prev.form_path) AS form_path,
  coalesce(cur.field_key, prev.field_key) AS field_key,
  CASE
    WHEN prev.field_key IS NULL THEN 'added'
    WHEN cur.field_key IS NULL THEN 'removed'
    WHEN cur.field_type <> prev.field_type THEN 'type_changed'
    ELSE 'required_changed'
  END                                     AS change_type,
  prev.field_type                         AS previous_field_type,
  cur.field_type                          AS current_field_type,
  coalesce(cur.field_label, prev.field_label) AS field_label,
  prev.captured_ts                        AS previous_snapshot_ts,
  cur.captured_ts                         AS current_snapshot_ts
FROM cur
FULL OUTER JOIN prev
  ON cur.form_path = prev.form_path AND cur.field_key = prev.field_key
WHERE EXISTS (SELECT 1 FROM prev)
  AND (
    prev.field_key IS NULL
    OR cur.field_key IS NULL
    OR cur.field_type <> prev.field_type
    OR cur.is_required <> prev.is_required
  );
