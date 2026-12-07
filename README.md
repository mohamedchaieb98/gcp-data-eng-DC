# Data Platform (GCP)

Central data platform on Google Cloud: one source of truth for **Product** and **Customer**.

```text
Sources (files, API, events) -> Dataflow (Beam/Java) -> BigQuery raw
   -> Dataform (merge, assertions) -> core -> datamarts
   -> propagation: Pub/Sub events + MongoDB -> Spring Boot APIs on Cloud Run
Orchestration: Cloud Composer (Airflow)   Infrastructure: Terraform   CI/CD: GitLab CI
```

## Repository structure

```text
data-platform/
├── docs/                    specifications, interface contracts, plan
│   ├── PLAN.md              step-by-step implementation plan (start here)
│   ├── specs/
│   └── contracts/
├── infrastructure/          Terraform (infrastructure only)
│   ├── modules/             storage, pubsub, bigquery, iam
│   └── environments/dev/    one folder per environment
├── ingestion-pipelines/     Java / Apache Beam on Dataflow
│   ├── src/main/java/com/dataplatform/{common,product,customer,propagation}
│   ├── src/test/java/
│   └── flex-template/
├── dataform/                BigQuery transformations (SQLX + JavaScript)
│   ├── definitions/{raw,core,datamarts,assertions}
│   └── includes/
├── orchestration/           Airflow DAGs (Python)
│   ├── dags/
│   └── tests/
├── api-services/            Spring Boot on Cloud Run
├── sample-data/             test files, events, mock responses
└── scripts/                 helper scripts
```

## Prerequisites check

Run each command and make sure it works:

```bash
git --version
java -version          # 17 or 21
mvn -version           # Maven 3.9+
terraform -version     # 1.5+
gcloud --version
gcloud auth list
docker --version       # for Flex Templates and Cloud Run
node --version         # 18+ (for the Dataform CLI)
python3 --version      # 3.10+ (Airflow DAG tests, scripts)
```

## How we work

- One step at a time, see `docs/PLAN.md`
- One Git commit (or branch) per step, with a clear message
- Never commit secrets, service account keys or `*.tfvars`
- Destroy costly resources (Composer, streaming jobs) after each session
