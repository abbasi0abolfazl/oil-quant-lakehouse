terraform {
  required_version = ">= 1.5.0"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
}

provider "aws" {
  region     = "us-east-1"
  access_key = "test"
  secret_key = "test"

  # جلوگیری از تماس با AWS واقعی (IAM / STS / Metadata)
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true

  # بسیار مهم برای MinIO/LocalStack/Floci: آدرس‌دهی path-style
  # چون روی localhost ساب‌دومین باکت (bucket.localhost) قابل resolve نیست
  s3_use_path_style = true

  endpoints {
    s3  = "http://localhost:4566"
    sqs = "http://localhost:4566"
  }
}

resource "aws_s3_bucket" "raw" {
  bucket = "oil-raw-data"
}

resource "aws_s3_bucket" "curated" {
  bucket = "oil-curated-data"
}

resource "aws_sqs_queue" "ingestion_events" {
  name = "oil-ingestion-events"
}
