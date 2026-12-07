# 10-Minute End-to-End Demo Guide

This runbook walks through the full **Product** data flow locally and on GCP.

## 1. Local Verification (0–3 min)

1. **Generate & validate sample data** (includes canonical `PRD-004821` / EAN `8806095123456`):
   ```bash
   python scripts/generate_sample_data.py --catalog-rows 2000 --split-rows 1000 --page-size 500 --events 100
   ```
2. **Run Beam pipeline unit tests** (`DirectRunner`, `TestPipeline`, `TestStream`, HTTP retry/pagination mock):
   ```bash
   cd ingestion-pipelines && mvn test
   ```
3. **Run Spring Boot API tests** (`@WebMvcTest`, `MockMvc`, service mapping):
   ```bash
   cd api-services && mvn test
   ```
4. **Run Airflow DAG structure tests** (in Python env with `orchestration/requirements.txt` installed):
   ```bash
   pytest orchestration/tests/ -v
   ```

## 2. Provision GCP Infrastructure (3–5 min)

```bash
cd infrastructure/environments/dev
cp terraform.tfvars.example terraform.tfvars   # set project_id, optional billing_account & alert_email
terraform init
terraform plan
terraform apply
```

*(Optional after first apply)* Uncomment the `backend "gcs"` block in `versions.tf` with `<project_id>-tfstate` and run `terraform init -migrate-state`.

Add runtime secret values out-of-band (never committed):
```bash
echo -n "dev-pricing-key" | gcloud secrets versions add pricing-api-key-dev --data-file=-
echo -n "<your-mongodb-atlas-uri>" | gcloud secrets versions add mongodb-uri-dev --data-file=-
```

## 3. Run the End-to-End Flow on GCP (5–8 min)

1. **Upload sample catalog & customer files + `.done` manifests to landing bucket:**
   ```bash
   gsutil cp sample-data/catalog/generated/* gs://<project_id>-dev-dp-landing/catalog/product/full/2024/11/05/
   gsutil cp sample-data/customer/generated/customer_* gs://<project_id>-dev-dp-landing/customer/crm/full/2024/11/05/
   ```
2. **Trigger Batch, Streaming, Dataform & Propagation flows** (`Product` and `Customer` Flex Templates + `core.product`, `core.product_price`, `core.customer`, `datamart.product_catalog`, `datamart.customer_360`).

## 4. Verify API & FinOps (8–10 min)

1. **Authenticated Cloud Run requests (Product + Customer):**
   ```bash
   TOKEN=$(gcloud auth print-identity-token)
   curl -H "Authorization: Bearer ${TOKEN}" https://<cloud-run-url>/v1/products/PRD-004821
   curl -H "Authorization: Bearer ${TOKEN}" "https://<cloud-run-url>/v1/products?ean=8806095123456"
   curl -H "Authorization: Bearer ${TOKEN}" https://<cloud-run-url>/v1/customers/CUS-000001
   curl -H "Authorization: Bearer ${TOKEN}" "https://<cloud-run-url>/v1/customers?email=camille.martin.1@example.com"
   ```
2. **Verify IAM protection** (unauthenticated call returns `401`/`403`):
   ```bash
   curl -i https://<cloud-run-url>/v1/products/PRD-004821
   ```
3. **FinOps query:** Run `scripts/finops_bq_audit.sql` in BigQuery to inspect `total_bytes_billed` per job.
4. **Cleanup:** Drain any streaming Dataflow job (`gcloud dataflow jobs drain <job-id> --region=europe-west1`) after the demo.
