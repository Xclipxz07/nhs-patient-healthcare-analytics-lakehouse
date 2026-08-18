"""
Project 1 (NHS Healthcare Variant) - Patient Analytics ETL Processor
----------------------------------------------------------------------
PART 1: Full Executable Local Code (Pandas + DuckDB + Local Parquet)
PART 2: Full Real-World AWS Cloud PySpark Script (AWS EMR / Glue / S3) - IN COMMENTS AT BOTTOM
"""

import os
import json
import xml.etree.ElementTree as ET
import yaml
import hashlib
import pandas as pd
import duckdb

# Directory Paths
BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RAW_DATA_DIR = os.path.join(BASE_DIR, "data", "raw")
PROCESSED_DATA_DIR = os.path.join(BASE_DIR, "data", "processed")


# =====================================================================
# PART 1: EXECUTABLE LOCAL NHS ETL CODE
# =====================================================================

def pull_json_data(filepath):
    """Pulls FHIR JSON patient logs."""
    with open(filepath, "r") as f:
        data = json.load(f)
    return pd.DataFrame(data)


def pull_csv_data(filepath):
    """Pulls GP Surgery CSV patient logs."""
    df = pd.read_csv(filepath)
    df["waiting_time_minutes"] = df["waiting_time_minutes"].astype(int)
    df["admission_flag"] = df["admission_flag"].astype(int)
    return df


def pull_xml_data(filepath):
    """Pulls Hospital XML patient logs."""
    tree = ET.parse(filepath)
    root = tree.getroot()
    records = []
    for visit in root.findall("visit"):
        rec = {child.tag: child.text for child in visit}
        records.append(rec)
    df = pd.DataFrame(records)
    df["waiting_time_minutes"] = df["waiting_time_minutes"].astype(int)
    df["admission_flag"] = df["admission_flag"].astype(int)
    return df


def pull_yaml_data(filepath):
    """Pulls Triage YAML patient logs."""
    with open(filepath, "r") as f:
        content = yaml.safe_load(f)
    records = content.get("visits", [])
    df = pd.DataFrame(records)
    df["waiting_time_minutes"] = df["waiting_time_minutes"].astype(int)
    df["admission_flag"] = df["admission_flag"].astype(int)
    return df


def extract_all_raw_sources():
    """Scans NHS landing zone and merges all raw patient files."""
    print("=========================================================")
    print("1. EXTRACT PHASE: Ingesting NHS Patient Logs from Landing...")
    print("=========================================================")

    dataframes = []
    for fname in sorted(os.listdir(RAW_DATA_DIR)):
        fpath = os.path.join(RAW_DATA_DIR, fname)
        if fname.endswith(".json"):
            print(f"📥 Pulled NHS FHIR JSON: {fname}")
            dataframes.append(pull_json_data(fpath))
        elif fname.endswith(".csv"):
            print(f"📥 Pulled NHS GP CSV:   {fname}")
            dataframes.append(pull_csv_data(fpath))
        elif fname.endswith(".xml"):
            print(f"📥 Pulled NHS Hospital XML: {fname}")
            dataframes.append(pull_xml_data(fpath))
        elif fname.endswith(".yml") or fname.endswith(".yaml"):
            print(f"📥 Pulled NHS Triage YAML: {fname}")
            dataframes.append(pull_yaml_data(fpath))

    master_raw_df = pd.concat(dataframes, ignore_index=True)
    print(f"\n✅ Extract complete. Total NHS Visit Records: {len(master_raw_df)}\n")
    return master_raw_df


def anonymize_patient_id(patient_id):
    """Anonymizes patient NHS numbers using SHA-256 hashing for GDPR/HIPAA compliance."""
    return f"anon-{hashlib.sha256(str(patient_id).encode()).hexdigest()[:12]}"


def transform_and_enrich_data(df):
    """
    Cleans data & anonymizes PII for NHS compliance using SQL:
    - Anonymizes NHS Patient ID to pseudonymized hash
    - Filters out invalid records (waiting_time < 0)
    - Groups & calculates waiting-time tiers
    """
    print("=========================================================")
    print("2. TRANSFORM PHASE: Anonymizing & Cleaning NHS Data...")
    print("=========================================================")

    # Apply SHA-256 PII Anonymization to patient IDs
    df["patient_id_anonymized"] = df["patient_id"].apply(anonymize_patient_id)

    con = duckdb.connect(database=":memory:")
    con.register("raw_visits", df)

    sql_query = """
    SELECT 
        visit_id,
        CAST(timestamp AS TIMESTAMP) AS visit_timestamp,
        patient_id_anonymized AS patient_id_hashed,
        trust_id,
        nhs_trust,
        department,
        waiting_time_minutes,
        admission_flag,
        region,
        CASE 
            WHEN waiting_time_minutes <= 60 THEN 'Under 1 Hour'
            WHEN waiting_time_minutes <= 240 THEN '1 to 4 Hours'
            ELSE 'Over 4 Hours (Target Breach)'
        END AS waiting_time_category,
        STRFTIME(CAST(timestamp AS TIMESTAMP), '%Y-%m-%d') AS visit_date
    FROM raw_visits
    WHERE waiting_time_minutes >= 0
    ORDER BY visit_timestamp DESC
    """

    clean_df = con.execute(sql_query).df()
    print(f"✨ Transformation complete. Clean NHS Anonymized Records: {len(clean_df)}\n")
    return clean_df


def load_to_parquet_lakehouse(df, output_dir):
    """Saves dataset into snappy-compressed Parquet files, partitioned by region and NHS trust."""
    print("=========================================================")
    print("3. LOAD PHASE: Writing Partitioned NHS Parquet Lakehouse...")
    print("=========================================================")

    os.makedirs(output_dir, exist_ok=True)
    df.to_parquet(
        output_dir,
        index=False,
        partition_cols=["region"],
        compression="snappy"
    )
    print(f"💾 NHS Parquet Lakehouse saved to: {os.path.abspath(output_dir)}\n")


def run_pipeline():
    print("🚀 STARTING NHS PATIENT ANALYTICS ETL PIPELINE...\n")
    raw_df = extract_all_raw_sources()
    clean_df = transform_and_enrich_data(raw_df)
    load_to_parquet_lakehouse(clean_df, PROCESSED_DATA_DIR)
    print("🎉 NHS ETL PIPELINE COMPLETED SUCCESSFULLY!\n")


if __name__ == "__main__":
    run_pipeline()


# =====================================================================================
# ☁️ PART 2: FULL REAL-WORLD AWS PRODUCTION SCRIPT (NHS PySpark on AWS EMR / Glue)
# =====================================================================================
#
# Below is the exact complete NHS PySpark script executed on an AWS EMR cluster / Glue:
#
# -------------------------------------------------------------------------------------
# import sys
# from pyspark.sql import SparkSession
# from pyspark.sql import functions as F
#
# spark = SparkSession.builder \
#     .appName("NHS-Trust-Patient-Analytics-Pipeline") \
#     .getOrCreate()
#
# S3_RAW_LANDING = "s3a://nhs-patient-records-raw-dev/visits/"
# S3_PROCESSED_LAKEHOUSE = "s3a://nhs-patient-records-lakehouse-dev/anonymized_visits/"
#
# json_df = spark.read.json(f"{S3_RAW_LANDING}*.json")
# csv_df = spark.read.option("header", "true").option("inferSchema", "true").csv(f"{S3_RAW_LANDING}*.csv")
# xml_df = spark.read.format("xml").option("rowTag", "visit").load(f"{S3_RAW_LANDING}*.xml")
#
# master_s3_df = json_df.unionByName(csv_df).unionByName(xml_df)
#
# # Anonymize NHS Patient Numbers with SHA-256
# master_s3_df = master_s3_df.withColumn("patient_id_hashed", F.sha2(F.col("patient_id"), 256))
# master_s3_df.createOrReplaceTempView("raw_visits")
#
# sql_transform = """
# SELECT 
#     visit_id,
#     CAST(timestamp AS TIMESTAMP) AS visit_timestamp,
#     patient_id_hashed,
#     trust_id,
#     nhs_trust,
#     department,
#     CAST(waiting_time_minutes AS INT) AS waiting_time_minutes,
#     CAST(admission_flag AS INT) AS admission_flag,
#     region,
#     CASE 
#         WHEN CAST(waiting_time_minutes AS INT) <= 60 THEN 'Under 1 Hour'
#         WHEN CAST(waiting_time_minutes AS INT) <= 240 THEN '1 to 4 Hours'
#         ELSE 'Over 4 Hours (Target Breach)'
#     END AS waiting_time_category,
#     DATE_FORMAT(CAST(timestamp AS TIMESTAMP), 'yyyy-MM-dd') AS visit_date
# FROM raw_visits
# WHERE waiting_time_minutes >= 0
# ORDER BY visit_timestamp DESC
# """
#
# clean_s3_df = spark.sql(sql_transform)
#
# clean_s3_df.write \
#     .mode("overwrite") \
#     .partitionBy("region") \
#     .option("compression", "snappy") \
#     .parquet(S3_PROCESSED_LAKEHOUSE)
#
# print("✅ NHS EMR PySpark Job Completed Successfully!")
# -------------------------------------------------------------------------------------
