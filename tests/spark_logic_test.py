# Checks the pipeline SQL logic in open-source Spark 4 (pip install pyspark==4.0.1).
# It swaps the Databricks-only parts (read_files, STREAM, AUTO CDC, the : path syntax)
# for plain Spark equivalents, so it tests the logic, not the pipeline runtime.
# Usage: python tests/spark_logic_test.py <landing folder> src/pipeline/transformations
import re, sys, glob
from pyspark.sql import SparkSession
LAND, SRC = sys.argv[1], sys.argv[2]
spark = SparkSession.builder.master("local[2]").config("spark.ui.enabled","false").config("spark.sql.session.timeZone","UTC").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

def sub(sql):
    sql = sql.replace("${landing_root}", LAND)
    for t in ["facility","visit_quarantine","visit_duplicate_candidate","visit","form_field_change","agg_visit_facility_month","agg_data_quality_facility"]:
        sql = re.sub(r"\$\{(silver|gold)_catalog\}\.\$\{domain_schema\}\."+t+r"\b", t, sql)
    sql = sql.replace("STREAM(field_visit_submission)", "field_visit_submission")
    # Databricks-only path syntax -> OSS variant_get
    def rep(m):
        col, path, typ = m.group(1), m.group(2), m.group(4)
        return f"variant_get({col}, '$.{path}', '{typ or 'variant'}')"
    sql = re.sub(r"\b([a-z_]+(?:\.[a-z_]+)?):(?!:)([A-Za-z_][\w.]*)(::(\w+(?:\(\d+,\s*\d+\))?))?", rep, sql)
    return sql

# bronze
for name, path, ml in [("field_visit_submission", LAND+"/submissions/", False), ("form_definition", LAND+"/forms/", True)]:
    df = spark.read.option("singleVariantColumn","payload").option("multiLine", ml).json(path)
    df.selectExpr("payload","_metadata.file_path AS __source_file","current_timestamp() AS __ingested_at").createOrReplaceTempView(name)
print("bronze rows", spark.table("field_visit_submission").count(), "form snapshots", spark.table("form_definition").count())

def body(sqlfile, name):
    txt = open(f"{SRC}/{sqlfile}").read()
    m = re.search(r"CREATE OR REFRESH (?:PRIVATE )?MATERIALIZED VIEW \S*?"+name+r"\b.*?\n(?:AS\s)?(.*?);\s*(?=\n--|\nCREATE|\Z)", txt, re.S)
    b = m.group(1)
    b = re.sub(r"^\s*COMMENT '.*?'\s*\n", "", b, flags=re.M)
    b = re.sub(r"^\s*AS\s", "", b.strip())
    return sub(b)

# reference
ref = open(f"{SRC}/02_reference.sql").read()
spark.read.option("header", True).schema("facility_code STRING, facility_name STRING, district STRING, is_active BOOLEAN, closed_date DATE").csv(LAND+"/reference/facilities.csv").createOrReplaceTempView("facility")

# silver checked view
s3 = open(f"{SRC}/03_silver_visit.sql").read()
view = re.search(r"CREATE TEMPORARY VIEW field_visit_checked AS(.*?);", s3, re.S).group(1)
spark.sql("CREATE OR REPLACE TEMP VIEW field_visit_checked AS " + sub(view))
# emulate AUTO CDC SCD1 with deletes
spark.sql("""CREATE OR REPLACE TEMP VIEW latest AS SELECT * FROM (
  SELECT *, row_number() OVER (PARTITION BY visit_id ORDER BY modified_ts DESC, __ingested_at DESC) rn FROM field_visit_checked) WHERE rn = 1""")
spark.sql("CREATE OR REPLACE TEMP VIEW visit AS SELECT * EXCEPT (raw_data, dq_issues, rn) FROM latest WHERE size(dq_issues) = 0")
spark.sql("CREATE OR REPLACE TEMP VIEW visit_quarantine AS SELECT * EXCEPT (rn) FROM latest WHERE size(dq_issues) > 0")
print("checked rows", spark.table("field_visit_checked").count(), "latest", spark.table("latest").count(),
      "silver", spark.table("visit").count(), "quarantine", spark.table("visit_quarantine").count())
spark.sql("SELECT d, count(*) n FROM visit_quarantine LATERAL VIEW explode(dq_issues) x AS d GROUP BY d ORDER BY n DESC").show()
spark.table("visit").printSchema()

for f, n in [("03_silver_visit.sql","visit_duplicate_candidate"),("04_silver_form_contract.sql","form_field_change"),
             ("05_gold.sql","agg_visit_facility_month"),("05_gold.sql","agg_data_quality_facility"),("06_checks.sql","check_quarantine_rate")]:
    q = body(f, n)
    if n == "check_quarantine_rate":
        q = q[q.index("WITH counts"):]
    spark.sql(f"CREATE OR REPLACE TEMP VIEW {n} AS {q}")
    print("==", n, spark.table(n).count())
    spark.table(n).show(8, truncate=60)
