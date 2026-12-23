# ============================================================
# Terraform remote state backend
# ============================================================

terraform {
  backend "s3" {
    bucket       = "cdebyte-oge-capstone-state-file"
    key          = "production/cde-project/terraform.tfstate"
    region       = "us-east-2"
    encrypt      = true
    use_lockfile = true
  }
}