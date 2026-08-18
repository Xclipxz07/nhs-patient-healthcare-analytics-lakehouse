# =====================================================================
# PART 1: NHS CORE INFRASTRUCTURE (AWS S3 & Glue Catalog)
# =====================================================================

terraform {
  required_version = ">= 1.0.0"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
}

provider "aws" {
  region = var.aws_region
}

# 1. KMS Encryption Key for NHS HIPAA/GDPR Compliance
resource "aws_kms_key" "nhs_kms_key" {
  description             = "KMS Encryption Key for NHS Patient Records S3 Buckets"
  deletion_window_in_days = 7
  enable_key_rotation     = true

  tags = {
    Project     = var.project_name
    Environment = var.environment
    Compliance  = "GDPR-HIPAA"
  }
}

# 2. AWS S3 Bucket - NHS Raw Landing Zone
resource "aws_s3_bucket" "nhs_raw_landing_bucket" {
  bucket = "${var.project_name}-raw-landing-${var.environment}"

  tags = {
    Name        = "NHS Raw Patient Visit Landing Bucket"
    Project     = var.project_name
    Environment = var.environment
  }
}

# 3. AWS S3 Bucket - NHS Processed Lakehouse (Anonymized Parquet)
resource "aws_s3_bucket" "nhs_processed_lakehouse_bucket" {
  bucket = "${var.project_name}-processed-lakehouse-${var.environment}"

  tags = {
    Name        = "NHS Processed Anonymized Parquet Lakehouse"
    Project     = var.project_name
    Environment = var.environment
  }
}

# 4. AWS Glue Catalog Database
resource "aws_glue_catalog_database" "nhs_analytics_db" {
  name        = "nhs_patient_analytics_db"
  description = "Glue Catalog Database for NHS Patient Waiting Times & Bed Analytics"
}
