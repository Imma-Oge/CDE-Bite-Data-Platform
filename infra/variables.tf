# ============================================================
# AWS configuration
# ============================================================

variable "region" {
  description = "AWS region for infrastructure provisioning"
  type        = string
  default     = "us-east-2"
}


# ============================================================
# Snowflake provider configuration
# ============================================================

variable "snowflake_organization_name" {
  description = "Snowflake organization name"
  type        = string
}

variable "snowflake_account_name" {
  description = "Snowflake account name"
  type        = string
}

variable "snowflake_user" {
  description = "Snowflake user responsible for infrastructure provisioning"
  type        = string
}

variable "snowflake_private_key" {
  description = "Private key for Snowflake key-pair authentication"
  type        = string
  sensitive   = true
}


# ============================================================
# Snowflake external stage credentials
# ============================================================

variable "stage_aws_access_key_id" {
  description = "AWS access key ID used by Snowflake external S3 stages"
  type        = string
  sensitive   = true
}

variable "stage_aws_secret_access_key" {
  description = "AWS secret access key used by Snowflake external S3 stages"
  type        = string
  sensitive   = true
}