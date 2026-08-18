# 🏥 NHS Patient Healthcare Analytics & Power BI — Real-World Architecture Master Guide

Welcome to the complete real-world architecture master guide for the **NHS Patient Healthcare Analytics & Emergency Waiting Times Pipeline** (`project1_nhs_patient_analytics`).

This document explains the end-to-end healthcare data engineering and business intelligence lifecycle—from raw medical record ingestion across the UK at midnight, cryptographic PII anonymization under GDPR, ephemeral big-data processing with PySpark on AWS EMR, to the live **Power BI Executive Hospital Dashboard** used by NHS Trust Directors every morning.

---

## 📑 Table of Contents
1. [Executive Summary & The Big Picture](#1-executive-summary--the-big-picture)
2. [The Healthcare Command Center Analogy](#2-the-healthcare-command-center-analogy)
3. [The 2:00 AM Minute-by-Minute Production Timeline](#3-the-200-am-minute-by-minute-production-timeline)
4. [Technical Deep Dive: Healthcare Compliance & Engineering](#4-technical-deep-dive-healthcare-compliance--engineering)
   - [Step 1: Multi-Format Medical Ingestion](#step-1-multi-format-medical-ingestion)
   - [Step 2: Cryptographic PII Anonymization (SHA-256 / GDPR)](#step-2-cryptographic-pii-anonymization-sha-256--gdpr)
   - [Step 3: PySpark 4-Hour Waiting Time Calculation](#step-3-pyspark-4-hour-waiting-time-calculation)
   - [Step 4: Regional Parquet Partitioning & Glue Cataloging](#step-4-regional-parquet-partitioning--glue-cataloging)
   - [Step 5: Ephemeral Server Teardown & Cloud Cost Optimization](#step-5-ephemeral-server-teardown--cloud-cost-optimization)
   - [Step 6: Slack Alerts & PagerDuty Safety Net](#step-6-slack-alerts--pagerduty-safety-net)
5. [The 08:30 AM Power BI Hospital Executive Dashboard](#5-the-0830-am-power-bi-hospital-executive-dashboard)
   - [Visual Layout & Wireframe](#visual-layout--wireframe)
   - [Core DAX Measures & Formulations](#core-dax-measures--formulations)
   - [Query Engines: Connecting Snowflake & Athena to Power BI](#query-engines-connecting-snowflake--athena-to-power-bi)
6. [Real-Life NHS Operations: The Daily SitRep & Clinical Routine](#6-real-life-nhs-operations-the-daily-sitrep--clinical-routine)
7. [Disaster Recovery & On-Call Healthcare Engineering](#7-disaster-recovery--on-call-healthcare-engineering)
8. [Senior Healthcare Data Engineer Interview Cheat Sheet](#8-senior-healthcare-data-engineer-interview-cheat-sheet)

---

## 1. Executive Summary & The Big Picture

```text
 ⏰ 02:00 AM          Airflow scheduler wakes up & checks S3 UK landing buckets
      │
      ▼
 📥 S3 Medical Bucket Ingests FHIR JSON, GP CSV, Hospital XML, and Triage YAML
      │
      ▼
 🔒 SHA-256 Hashing   PySpark strips real NHS Numbers & hashes them for GDPR compliance
      │
      ▼
 ⚙️ EMR PySpark       Calculates 4-Hour A&E Tiers, converts to Parquet, partitions by Region
      │
      ▼
 🕷️ Glue Catalog      Updates Data Catalog so Snowflake and Athena can query partitions
      │
      ▼
 📉 Cost Saver        Destroys all 20 EC2 worker servers automatically
      │
      ├─────────────────────────────────────────┐
      ▼ (If SUCCESS 🟢)                         ▼ (If FAILURE 🔴)
 💬 Slack Notification                     📟 PagerDuty Alert
 "NHS Patient Pipeline Succeeded in 28m!"  Pages on-call Data Engineer
      │                                    to fix issue before SLA
      ▼
 📊 08:30 AM Power BI Command Center
 Hospital Directors make life-saving staffing & bed capacity decisions
```

**The Goal**: Ingest 1.4+ million patient visit records across all UK NHS Trusts, anonymize patient identities under strict GDPR laws, compute national emergency waiting-time metrics, and deliver audited **Power BI dashboards** by 08:30 AM every morning.

---

## 2. The Healthcare Command Center Analogy

| Technical Component | Everyday Hospital Analogy | What it does in the NHS Pipeline |
| :--- | :--- | :--- |
| **FHIR JSON, CSV, XML, YAML** | 📋 Mixed Medical Charts | Patient records arriving from GP clinics, A&E tablets, and hospital databases. |
| **S3 Raw Landing Bucket** | 🏥 Central Medical Records Archive | Secure UK cloud storage (`eu-west-2`) where encrypted logs arrive continuously. |
| **SHA-256 Hashing Engine** | 🔏 Identity Masking Machine | Strips real NHS Numbers and assigns permanent secret pseudonymous IDs. |
| **PySpark on AWS EMR** | 🧑‍⚕️ Automated Chief Medical Audit Team | High-speed parallel processing in RAM calculating waiting times and breach risks. |
| **Parquet Files** | 🗄️ Microfilm Compressed Folders | High-speed, 90% compressed columnar health data storage. |
| **Partitioning (`region=...`)** | 🏷️ Regional Hospital Wings | Speeds up SQL queries by segregating London, Manchester, Birmingham data. |
| **AWS Glue / Athena / Snowflake** | 🩺 Instant Clinical Search Console | Allows Power BI to run sub-second queries across millions of patient rows. |
| **Power BI Dashboard** | 📺 Emergency Room Big TV Screen | Visual command center displaying live 4-Hour target compliance and bed bottlenecks. |
| **Apache Airflow (DAG)** | ⏰ Automated Night Auditor | Schedules the pipeline to run automatically at 02:00 AM UTC. |

---

## 3. The 2:00 AM Minute-by-Minute Production Timeline

### 🕒 00:00 – 02:00 AM: The Hospital Shift Settlement Buffer
- GP practices and late-night A&E triage centers finish buffering their daily admissions into **AWS S3** in London (`eu-west-2`).
- By 02:00 AM, yesterday's healthcare records are officially locked and ready for processing.

### 🕒 02:00 AM: Airflow Wakes Up (`S3KeySensor`)
- **Apache Airflow (AWS MWAA)** triggers the DAG `nhs_nightly_patient_analytics`.
- Checks that all regional files (London, Manchester, Birmingham, Leeds, Glasgow, Bristol) have landed in S3.

### 🕒 02:05 AM: Spinning Up the EMR PySpark Cluster
- Airflow launches a secure **AWS EMR Cluster** inside a private AWS VPC in London (`eu-west-2`) to adhere to UK Data Residency laws.

### 🕒 02:08 – 02:25 AM: Distributed PySpark Processing & GDPR Anonymization
- **Step A: Identity Hashing**: PySpark applies cryptographic SHA-256 hashing to all patient NHS numbers (`NHS-984218` ➔ `anon-a7f3b892c4`).
- **Step B: Data Cleansing**: Filters out invalid timestamps or negative wait times.
- **Step C: NHS 4-Hour Performance Tiering**:
  ```sql
  CASE 
      WHEN waiting_time_minutes <= 60  THEN 'Under 1 Hour (Fast Triage)'
      WHEN waiting_time_minutes <= 240 THEN '1 to 4 Hours (Standard Care)'
      ELSE 'Over 4 Hours (Target Breach Warning)'
  END AS waiting_time_category
  ```
- **Step D: Parquet Lakehouse Export**: Writes snappy-compressed Parquet partitioned by `region` and `department`.

### 🕒 02:28 AM: Updating AWS Glue Data Catalog
- Glue Crawler registers the new day's partition.
- **Snowflake** and **AWS Athena** are immediately updated with zero server downtime.

### 🕒 02:30 AM: Cloud Server Destruction (Saving Public Funds)
- PySpark job finishes. Airflow terminates all 20 EC2 worker nodes.
- NHS pays only for **25 minutes of compute time**, saving millions in cloud budget annually.

### 🕒 02:32 AM: Automated Slack Notification
- Airflow posts to `#team-nhs-data-ops` in Slack:
  > 🟢 **Daily Patient Analytics Pipeline Succeeded!**  
  > • **Visits Processed**: 1,420,500 patient records  
  > • **National 4-Hour Compliance**: 91.4%  
  > • **Status**: Ready for Power BI morning briefing.

---

## 4. Technical Deep Dive: Healthcare Compliance & Engineering

### Step 1: Multi-Format Medical Ingestion
Healthcare ecosystems use diverse clinical data standards:
- **FHIR JSON** (*Fast Healthcare Interoperability Resources*): Modern digital health apps and ambulance telemetry.
- **GP Clinic CSV**: Daily patient sign-in sheets.
- **Hospital PAS XML**: Legacy patient administration mainframe exports.
- **A&E Triage YAML**: Emergency triage tablet logs.

---

### Step 2: Cryptographic PII Anonymization (SHA-256 / GDPR)
Under the **UK Data Protection Act 2018** and **GDPR**, storing unhashed NHS numbers in a data lake is a severe legal violation.

In [`src/etl_processor.py`](file:///Users/prabhat/Documents/practice/project1_nhs_patient_analytics/src/etl_processor.py):
```python
import hashlib

def anonymize_patient_id(patient_id):
    """Converts real patient NHS number into a one-way secure cryptographic hash."""
    return f"anon-{hashlib.sha256(str(patient_id).encode()).hexdigest()[:12]}"
```
*Benefit*: Medical analysts can track repeat hospital visits across different days without ever seeing the patient's real personal identity.

---

### Step 3: Regional Parquet Partitioning & Glue Cataloging
Files are structured hierarchically:
```text
s3://nhs-patient-lakehouse/
├── region=London/
│   ├── department=A&E/data_01.parquet
│   └── department=Cardiology/data_02.parquet
├── region=Manchester/
└── region=Birmingham/
```
**Partition Pruning**: When a London hospital queries its own A&E department, the database skips 95% of the UK dataset, returning answers in **under 500 milliseconds**.

---

## 5. The 08:30 AM Power BI Hospital Executive Dashboard

At 08:30 AM, the **Hospital Chief Executive**, **Head of Nursing**, and **Bed Capacity Managers** hold their daily morning briefing and open **Power BI**.

### Visual Layout & Wireframe

```
┌────────────────────────────────────────────────────────────────────────────────────────┐
│  🏥 NHS TRUST EMERGENCY PERFORMANCE COMMAND CENTER                                      │
├───────────────────┬───────────────────┬────────────────────┬───────────────────────────┤
│  TOTAL ADMISSIONS │  AVG WAIT TIME    │ 4-HOUR COMPLIANCE  │  TARGET BREACHES          │
│    1,420,500      │     138 mins      │       91.4%        │     122,163 (⚠️ Alert)    │
├───────────────────┴───────────────────┴────────────────────┴───────────────────────────┤
│                                                                                        │
│  📊 [Visual 1: Waiting-Time Category Breakdown (Donut Chart)]                          │
│     🟢 Under 1 Hour (Fast Triage): 45.0%                                               │
│     🟡 1 to 4 Hours (Standard Care): 46.4%                                             │
│     🔴 Over 4 Hours (Target Breach): 8.6%                                              │
│                                                                                        │
│  🗺️ [Visual 2: UK Regional Hospital Performance Map]                                  │
│     • London: Guy's & St Thomas' Trust ➔ Avg Wait: 112 mins | 94.2% Compliance         │
│     • Birmingham: Queen Elizabeth Hospital ➔ Avg Wait: 185 mins | 86.1% (Breach Warning)│
│     • Manchester: Manchester Royal Infirmary ➔ Avg Wait: 140 mins | 91.0%              │
│                                                                                        │
│  📈 [Visual 3: Emergency Influx by Hour of Day (Area Chart)]                           │
│     Surge peaks from 19:00 to 23:00 ➔ Signals need for night-shift doctor re-allocation │
│                                                                                        │
└────────────────────────────────────────────────────────────────────────────────────────┘
```

---

### Core DAX Measures & Formulations

Inside Power BI, the following DAX calculations power the KPI cards:

#### 1. Total Patient Visits
```dax
Total_Patient_Visits = COUNTROWS(nhs_patient_visits)
```

#### 2. Average Waiting Time (Minutes)
```dax
Avg_Waiting_Time_Minutes = AVERAGE(nhs_patient_visits[waiting_time_minutes])
```

#### 3. NHS 4-Hour Target Compliance Rate (Target $\ge 95\%$)
```dax
NHS_4Hour_Compliance_Rate = 
DIVIDE(
    CALCULATE(
        COUNTROWS(nhs_patient_visits),
        nhs_patient_visits[waiting_time_minutes] <= 240
    ),
    COUNTROWS(nhs_patient_visits),
    0
)
```

#### 4. Total Target Breaches (> 4 Hours)
```dax
Total_Breaches = 
CALCULATE(
    COUNTROWS(nhs_patient_visits),
    nhs_patient_visits[waiting_time_minutes] > 240
)
```

#### 5. Conditional Formatting Alert Color
```dax
Compliance_Status_Color = 
IF([NHS_4Hour_Compliance_Rate] >= 0.95, "#10B981", "#EF4444") -- Green if >=95%, Red if breached
```

---

## 6. Real-Life NHS Operations: The Daily SitRep & Clinical Routine

In the UK National Health Service, this pipeline reflects the exact operational reality:

```
[ 00:00 - 02:00 ] EHR Data Day Closes (Epic / Cerner / SystmOne / EMIS Web)
                         │
                         ▼
[ 02:00 - 02:35 ] Automated Cloud ETL (AWS eu-west-2) + Pseudonymisation at Source
                         │
                         ▼
[ 08:30 AM ]      Daily Hospital "Bed & Capacity Meeting" (Power BI Review)
                         │
                         ▼
[ 11:00 AM ]      National Submission to NHS England & DHSC (Westminster)
```

### 1. The Legal Mandate: The Daily "SitRep"
Every NHS Foundation Trust is legally required to submit a daily **SitRep (Situation Report)** to **NHS England**:
- **Why?** It tracks winter pressures, flu surges, bed occupancy rates, and ambulance handover delays.
- **Source Systems**: Real NHS hospital data flows from electronic patient record (EPR) systems:
  - **Epic Systems** (e.g. UCLH, Guy's and St Thomas')
  - **Cerner Millennium** (e.g. Barts Health, St George's)
  - **SystmOne (TPP)** & **EMIS Web** (Powering 95% of UK GP clinics)

### 2. Information Governance: "Pseudonymisation at Source"
- The NHS Information Governance (IG) framework strictly forbids loading plain patient identifiers into analytics data lakes.
- The pipeline executes **Pseudonymisation at Source** at 02:00 AM, replacing direct identifiers with cryptographic digests so researchers and analysts can safely model patient flow without risking privacy breaches.

### 3. The 08:30 AM Hospital "Bed Meeting" (Clinical Value)
At 08:30 AM, Clinical Directors, Bed Managers, and Matrons gather to review the Power BI dashboard:
- **Decision 1**: *"A&E in Birmingham had an 8.6% breach rate last night. Re-route non-emergency ambulances to Coventry."*
- **Decision 2**: *"ICU bed occupancy is at 94%. Defer elective non-urgent surgeries today to reserve emergency capacity."*

### 4. 11:00 AM National Government Submission
At 11:00 AM, aggregated data rolls up to the **Department of Health and Social Care (DHSC)** in London:
- Ministers and national operational directors allocate additional funding, deploy emergency strike medical teams, or dispatch mutual-aid support to struggling hospital trusts.

---

## 7. Disaster Recovery & On-Call Healthcare Engineering

```text
[ 02:15 AM ] Ingestion Failure / Corrupt Medical Batch
                    │
                    ▼
[ 02:16 AM ] Airflow automatically retries (Retry 1 of 2)
                    │
                    ▼
[ 02:22 AM ] Task fails again (Retries Exhausted)
                    │
                    ▼
[ 02:23 AM ] PagerDuty calls the on-call Healthcare Data Engineer
                    │
                    ▼
[ 02:28 AM ] Engineer joins Slack War Room #inc-nhs-pipeline, resolves issue
                    │
                    ▼
[ 03:00 AM ] Pipeline succeeds — Hospital Directors receive accurate morning data!
```

---

## 8. Senior Healthcare Data Engineer Interview Cheat Sheet

When interviewing for healthcare and public sector data engineering roles, highlight these key points:

1. **Regulatory Compliance**: *"We enforced strict GDPR compliance by implementing SHA-256 cryptographic hashing on patient identifiers during the transformation phase."*
2. **Data Residency**: *"All AWS resources (S3, EMR, Athena) were strictly provisioned in `eu-west-2` (London) via Terraform to guarantee UK data sovereignty."*
3. **Multi-Format Ingestion**: *"We handled diverse clinical formats including modern FHIR JSON, legacy hospital PAS XML, GP clinic CSVs, and triage YAML."*
4. **National Operational Context**: *"Our pipeline feeds the daily NHS SitRep reporting workflow, enabling hospital leadership to make data-driven bed capacity decisions during 08:30 AM clinical huddles."*
5. **Business Intelligence Delivery**: *"We integrated Snowflake with Power BI using DirectQuery and custom DAX measures to deliver executive 4-Hour A&E compliance reporting for hospital leadership."*
