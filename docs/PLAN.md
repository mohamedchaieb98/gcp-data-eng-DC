# Implementation plan

Work one step at a time. Tick the box only when the "done when" check passes.

## Working rules

- One Git branch or commit per step (or logical milestone)
- Run `terraform plan` and read it before every `apply`
- Use a dedicated GCP project, with a **budget alert** set in step 1
- Costly resources: Cloud Composer, streaming Dataflow jobs, Cloud Run min-instances. Create them only for a work session, then destroy them.

## Status Summary

- **Code & local unit verification:** Complete for both **Product** and **Customer** flows (`terraform validate` passes, `ingestion-pipelines` `mvn test` 12/12 + shaded JAR built, `api-services` `mvn test` 10/10 + JAR built, `py_compile` passes, sample data generator validated).
- **Remaining:** Live execution against GCP, BigQuery/Dataform, MongoDB Atlas, Airflow/`pytest`, and GitHub Actions CI/CD.

## Steps

- [x] **Step 0 - Project structure and Git**
  Deliverable: the repository skeleton, first commit (`38eb2b5`), plus Product & Customer commits.
  Done when: `git log` shows the commits and repository hygiene (`.gitignore`) is in place.

- [ ] **Step 1 - GCP foundation (Terraform)**
  Deliverable: GCP project settings, enabled APIs, Terraform state bucket, Artifact Registry, service accounts (`iam` module), Secret Manager containers, billing budget alert.
  Local status: Written and validated (`terraform fmt -check`, `terraform validate`).
  Remaining: Create `infrastructure/environments/dev/terraform.tfvars`, run `terraform apply`, uncomment GCS `backend "gcs"` in `versions.tf`, and verify `terraform plan` shows no changes.
  Done when: `terraform plan` shows no changes after `apply`.

- [ ] **Step 2 - Storage, messaging and BigQuery (Terraform)**
  Deliverable: landing and dataflow buckets (`storage`), Pub/Sub topics/subscriptions/DLQs for Product & Customer (`pubsub`), BigQuery datasets `raw`, `core`, `datamart`, `ops` + raw/ops tables (`bigquery`).
  Local status: Written and validated (`terraform validate`).
  Remaining: Run `terraform apply` in `infrastructure/environments/dev/`.
  Done when: resources are visible in the console and in `terraform state list`.

- [x] **Step 3 - Sample data and contracts**
  Deliverable: catalog CSV generator (up to 150,000 products) + `.done` manifest, CRM customer CSV generator + `.done` manifest, pricing mock responses & HTTP server (`scripts/mock_pricing_api.py`), product & customer e-commerce event generators, JSON schemas in `docs/contracts/`, and 12-part specs in `docs/specs/`.
  Done when: `python scripts/generate_sample_data.py` generates and validates all files and events against the contracts.

- [ ] **Step 4 - Batch ingestion (Beam, Java)**
  Deliverable: `CatalogIngestionPipeline` -> `raw.catalog_product` and `CrmCustomerIngestionPipeline` -> `raw.crm_customer` using shared `GcsDeliveryHelper`, `.done` row-count & >20% drop guards, `ops.rejected_records`, Flex Template specs, and unit tests.
  Local status: Implemented; `CatalogFileTransformTest` & `CrmCustomerFileTransformTest` pass on `DirectRunner`, shaded JAR packaged.
  Remaining: Run Flex Templates on Dataflow against `dev` GCS landing bucket and verify rows in BigQuery.
  Done when: tests pass on the DirectRunner and a Dataflow run loads the sample files.

- [ ] **Step 5 - Pricing API ingestion (batch)**
  Deliverable: `PricingIngestionPipeline` & `PricingApiClient` pulling paginated prices with Secret Manager auth, 5xx retries, and 4xx fail-fast into `raw.pricing_price`.
  Local status: Implemented; `PricingApiClientTest` & `PricingValidationTransformTest` pass.
  Remaining: Store `pricing-api-key-dev` secret version and run against mock/dev Pricing API into `raw.pricing_price`.
  Done when: a run loads the mock prices and failures are retried.

- [ ] **Step 6 - Streaming ingestion (Pub/Sub to raw)**
  Deliverable: `EcommerceEventStreamingPipeline` -> `raw.ecommerce_product` and `EcommerceCustomerStreamingPipeline` -> `raw.ecommerce_customer`, with `event_id` deduplication, Storage Write API sink, and DLQ routing.
  Local status: Implemented; `TestStream` unit tests (`ValidateAndMapEcommerceTransformTest`, `ValidateAndMapCustomerEventTransformTest`) pass.
  Remaining: Launch streaming Dataflow jobs briefly in `dev`, publish valid + invalid test events, verify `raw` tables & DLQ topics, then `drain` the jobs.
  Done when: published test events appear in `raw` and an invalid event reaches the dead-letter topic.

- [ ] **Step 7 - Dataform core and datamarts**
  Deliverable: incremental merge models (`core.product`, `core.product_price`, `core.customer`), PII-masked `datamart.customer_360`, `datamart.product_catalog`, `includes/helpers.js`, and integrity assertions.
  Local status: SQLX models, JS helpers, and assertions written (Dataform CLI was not on local PATH).
  Remaining: Run `dataform compile` and `dataform run` against `dev` BigQuery, verify assertions pass, and test failure on a deliberate duplicate.
  Done when: a Dataform run builds core, assertions pass, and a deliberate duplicate fails an assertion.

- [ ] **Step 8 - Orchestration (Airflow)**
  Deliverable: 7 Airflow DAGs (`catalog_product_daily`, `catalog_product_weekly_full`, `pricing_ingestion_dag`, `ecommerce_core_refresh_dag`, `crm_customer_daily`, `crm_customer_weekly_full`, `ecommerce_customer_core_refresh_dag`) + `orchestration/tests/test_dags.py`.
  Local status: All DAGs and tests pass `py_compile` (`pytest` / `apache-airflow` not installed in local system Python).
  Remaining: Run `pytest orchestration/tests/ -v` in an environment with `orchestration/requirements.txt` installed, then test in a short Cloud Composer session.
  Done when: the DAG runs end to end (locally, then on Composer for a short session).

- [ ] **Step 9 - Propagation and MongoDB**
  Deliverable: `ProductPropagationPipeline` and `CustomerPropagationPipeline` syncing `core`/`datamart` changes to MongoDB (`products`, `customers`) and Pub/Sub (`product-updated-events`, `customer-updated-events`).
  Local status: Implemented; `ProductCatalogViewTest` & `CustomerCatalogViewTest` pass.
  Remaining: Add `mongodb-uri-dev` secret version (MongoDB Atlas free tier) and run propagation jobs against BigQuery + MongoDB.
  Done when: a change in `core` appears in MongoDB and as an event.

- [ ] **Step 10 - Spring Boot API on Cloud Run**
  Deliverable: `ProductController` (`/v1/products/{id}`, `?ean=`, `?brand=&category=`), `CustomerController` (`GET /v1/customers/{id}`, `?email=`, `POST /v1/customers`), MongoDB repositories/indexes, `@RestControllerAdvice`, `Dockerfile`, and tests.
  Local status: Implemented; `mvn test` passes 10/10 (`MockMvc` + Mockito) and JAR packaged.
  Remaining: Build & deploy container to Cloud Run with `--no-allow-unauthenticated` and verify authenticated vs unauthenticated `curl`.
  Done when: an authenticated curl returns the resource, and an unauthenticated call is refused.

- [ ] **Step 11 - CI/CD**
  Deliverable: GitHub Actions workflow (`.github/workflows/ci-cd.yml`) running Maven/pytest/Terraform checks, `terraform-plan` on PR, `terraform-apply` and Flex Template/Cloud Run deploy on merge using `GCP_ADC_JSON`.
  Local status: Workflow written and updated for `GCP_ADC_JSON` + Product/Customer Flex Templates.
  Remaining: Configure `GCP_ADC_JSON` secret and `GCP_PROJECT_ID` variable in GitHub, open a PR, and verify checks + merge deploy succeed.
  Done when: a merge request runs the checks, and a merge deploys.

- [ ] **Step 12 - Monitoring, documentation and demo**
  Deliverable: Cloud Monitoring alerts (`monitoring` Terraform module: Pub/Sub oldest unacked age, DLQ backlog, Dataflow job failed), FinOps query (`scripts/finops_bq_audit.sql`), specs, and 10-minute demo script (`docs/DEMO.md`).
  Local status: Monitoring module validated in Terraform; FinOps script and `docs/DEMO.md` written.
  Remaining: Apply `monitoring` module in `dev` (optionally add `alert_email` and Composer/Customer DLQ alerts if desired) and run the full `docs/DEMO.md` walkthrough end to end.
  Done when: you can demo the full flow and answer questions about each component.
