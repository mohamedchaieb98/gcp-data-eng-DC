# Infrastructure (Terraform)

Terraform manages infrastructure only: buckets, Pub/Sub topics and subscriptions,
BigQuery datasets, service accounts, IAM, secrets.
Applications (Dataflow jobs, Cloud Run services, DAGs, Dataform models) are deployed by CI/CD.

```text
modules/       reusable building blocks (storage, pubsub, bigquery, iam)
environments/  one folder per environment (dev now, preprod and prod later)
```

Usage:

```bash
cd environments/dev
cp terraform.tfvars.example terraform.tfvars   # then edit project_id
terraform init
terraform plan
terraform apply
```
