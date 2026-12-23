terraform {
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }

    snowflake = {
      source  = "snowflakedb/snowflake"
      version = "2.25.0"
    }
  }
}


# ============================================================
# AWS provider
# ============================================================

# Authentication uses the AWS credential provider chain.

provider "aws" {
  region = var.region
}


# ============================================================
# Snowflake provider
# ============================================================

# Authentication credentials are supplied externally.

provider "snowflake" {
  organization_name = var.snowflake_organization_name
  account_name      = var.snowflake_account_name
  user              = var.snowflake_user
  role              = "ACCOUNTADMIN"

  authenticator = "SNOWFLAKE_JWT"
  private_key   = var.snowflake_private_key
}