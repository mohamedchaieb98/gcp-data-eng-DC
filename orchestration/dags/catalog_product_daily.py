import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.google.cloud.operators.dataflow import DataflowStartFlexTemplateOperator
from airflow.providers.google.cloud.operators.dataform import (
    DataformCreateCompilationResultOperator,
    DataformCreateWorkflowInvocationOperator,
)
from airflow.providers.google.cloud.sensors.gcs import GCSObjectsWithPrefixExistenceSensor

PROJECT_ID = os.environ.get("GCP_PROJECT_ID", "your-gcp-project-id")
REGION = os.environ.get("GCP_REGION", "europe-west1")
ENV = os.environ.get("DATA_PLATFORM_ENV", "dev")
LANDING_BUCKET = os.environ.get("LANDING_BUCKET", f"{PROJECT_ID}-{ENV}-dp-landing")
DATAFLOW_BUCKET = os.environ.get("DATAFLOW_BUCKET", f"{PROJECT_ID}-{ENV}-dp-dataflow")
DATAFORM_REPO = os.environ.get("DATAFORM_REPOSITORY_ID", "data-platform")

DEFAULT_ARGS = {
    "owner": "data-platform",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "sla": timedelta(hours=4),
}

with DAG(
    dag_id="catalog_product_daily",
    description="Daily delta ingestion of PIM product catalog -> Dataform core/datamart -> propagation",
    schedule="0 2 * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["catalog", "product", "batch"],
) as dag:

    wait_for_done_file = GCSObjectsWithPrefixExistenceSensor(
        task_id="wait_for_done_file",
        bucket=LANDING_BUCKET,
        prefix="catalog/product/delta/{{ ds.replace('-', '/') }}/product_delta_",
        mode="reschedule",
        poke_interval=60,
        timeout=4 * 3600,
    )

    ingest_catalog = DataflowStartFlexTemplateOperator(
        task_id="ingest_catalog",
        project_id=PROJECT_ID,
        location=REGION,
        body={
            "launchParameter": {
                "jobName": "catalog-product-delta-{{ ds_nodash }}",
                "containerSpecGcsPath": f"gs://{DATAFLOW_BUCKET}/templates/catalog-ingestion.json",
                "parameters": {
                    "targetProject": PROJECT_ID,
                    "rawTable": "raw.catalog_product",
                    "inputDirectory": (
                        f"gs://{LANDING_BUCKET}/catalog/product/delta/{{{{ ds.replace('-', '/') }}}}/"
                    ),
                    "archiveDirectory": (
                        f"gs://{LANDING_BUCKET}/archive/catalog/product/delta/{{{{ ds.replace('-', '/') }}}}/"
                    ),
                    "errorDirectory": (
                        f"gs://{LANDING_BUCKET}/error/catalog/product/delta/{{{{ ds.replace('-', '/') }}}}/"
                    ),
                    "loadType": "delta",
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
                "included_tags": ["catalog", "core", "datamart"],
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
                "jobName": "product-propagation-{{ ds_nodash }}",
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

    wait_for_done_file >> ingest_catalog >> compile_dataform >> run_dataform >> propagate_product
