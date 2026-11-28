output "data_lake_bucket" {
  description = "Nombre del bucket S3 del Data Lake"
  value       = aws_s3_bucket.data_lake.bucket
}

output "glue_databases" {
  description = "Bases de datos creadas en Glue"
  value = {
    for domain, database in aws_glue_catalog_database.domains :
    domain => database.name
  }
}

output "floci_endpoint" {
  description = "Endpoint local de Floci"
  value       = "http://localhost:4566"
}

output "product_glue_jobs" {
  description = "Glue Jobs administrados por Terraform."
  value = {
    for key, job in aws_glue_job.product_jobs :
    key => job.name
  }
}

output "product_glue_scripts" {
  description = "Ubicaciones S3 de los scripts."
  value = {
    for key, obj in aws_s3_object.glue_scripts :
    key => "s3://${obj.bucket}/${obj.key}"
  }
}
