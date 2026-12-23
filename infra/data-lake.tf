
resource "aws_s3_bucket" "cdebite-oge-datalake" {
  bucket = "cdebite-oge-capstone-datalake"

  tags = {
    Name        = "CDE Project Data Lake"
    Environment = "production"
    Team        = "cdebite-oge"
  }
}