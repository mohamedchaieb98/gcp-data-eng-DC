import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.google.cloud.operators.dataflow import DataflowStartFlexTemplateOperator
from airflow.providers.google.cloud.operators.dataform import (
    DataformCreateCompilationResultOperator,
    DataformCreateWorkflowInvocationOperator,
)

PROJECT_ID = os.environ.get("GCP_PROJECT_ID", "your-gcp-project-id")
REGION = os.environ.get("GCP_REGION", "europe-west1")
ENV = os.environ.get("DATA_PLATFORM_ENV", "dev")
DATAFLOW_BUCKET = os.environ.get("DATAFLOW_BUCKET", f"{PROJECT_ID}-{ENV}-dp-dataflow")
DATAFORM_REPO = os.environ.get("DATAFORM_REPOSITORY_ID", "data-platform")
PRICING_API_URL = os.environ.get("PRICING_API_URL", "https://pricing-api.internal/prices")

with DAG(
    dag_id="pricing_ingestion_dag",
    description="Incremental pull from Pricing REST API -> Dataform core.product_price -> propagation",
    schedule="0 */6 * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "data-platform",
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
    },
    tags=["pricing", "product", "api"],
) as dag:

    ingest_pricing = DataflowStartFlexTemplateOperator(
        task_id="ingest_pricing",
        project_id=PROJECT_ID,
        location=REGION,
        body={
            "launchParameter": {
                "jobName": "pricing-ingestion-{{ ds_nodash }}-{{ ts_nodash }}",
                "containerSpecGcsPath": f"gs://{DATAFLOW_BUCKET}/templates/pricing-ingestion.json",
                "parameters": {
                    "targetProject": PROJECT_ID,
                    "rawTable": "raw.pricing_price",
                    "apiBaseUrl": PRICING_API_URL,
                    "apiKeySecretId": f"pricing-api-key-{ENV}",
                    "updatedSince": "{{ data_interval_start.isoformat() }}",
                },
            }
        },
        wait_until_finished=True,
    )

    compile_dataform = DataformCreateCompilationResultOperator(
        task_id="compile_dataform",
        project_id=PROJECT_ID,
        region=REGION,
        repository_id=DATAFORM_REPO,
        compilation_result={"git_commitish": "main"},
    )

    run_dataform = DataformCreateWorkflowInvocationOperator(
        task_id="run_dataform",
        project_id=PROJECT_ID,
        region=REGION,
        repository_id=DATAFORM_REPO,
        workflow_invocation={
            "compilation_result": "{{ task_instance.xcom_pull('compile_dataform')['name'] }}",
            "invocation_config": {
                "included_tags": ["pricing", "core", "datamart"],
                "transitive_dependencies_included": True,
            },
        },
    )

    propagate_product = DataflowStartFlexTemplateOperator(
        task_id="propagate_product",
        project_id=PROJECT_ID,
        location=REGION,
        body={
            "launchParameter": {
                "jobName": "pricing-propagation-{{ ds_nodash }}-{{ ts_nodash }}",
                "containerSpecGcsPath": f"gs://{DATAFLOW_BUCKET}/templates/product-propagation.json",
                "parameters": {
                    "targetProject": PROJECT_ID,
                    "updatedSince": "{{ data_interval_start.isoformat() }}",
                    "outputTopic": f"projects/{PROJECT_ID}/topics/product-updated-events-{ENV}",
                },
            }
        },
        wait_until_finished=True,
    )

    ingest_pricing >> compile_dataform >> run_dataform >> propagate_product
