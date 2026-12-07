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

with DAG(
    dag_id="catalog_product_weekly_full",
    description="Weekly full catalog load (Sunday 02:00 UTC) for resync and soft-delete detection",
    schedule="0 2 * * 0",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "data-platform",
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
        "sla": timedelta(hours=4),
    },
    tags=["catalog", "product", "full"],
) as dag:

    wait_for_full_done = GCSObjectsWithPrefixExistenceSensor(
        task_id="wait_for_full_done",
        bucket=LANDING_BUCKET,
        prefix="catalog/product/full/{{ ds.replace('-', '/') }}/product_full_",
        mode="reschedule",
        poke_interval=60,
        timeout=4 * 3600,
    )

    ingest_catalog_full = DataflowStartFlexTemplateOperator(
        task_id="ingest_catalog_full",
        project_id=PROJECT_ID,
        location=REGION,
        body={
            "launchParameter": {
                "jobName": "catalog-product-full-{{ ds_nodash }}",
                "containerSpecGcsPath": f"gs://{DATAFLOW_BUCKET}/templates/catalog-ingestion.json",
                "parameters": {
                    "targetProject": PROJECT_ID,
                    "rawTable": "raw.catalog_product",
                    "inputDirectory": (
                        f"gs://{LANDING_BUCKET}/catalog/product/full/{{{{ ds.replace('-', '/') }}}}/"
                    ),
                    "archiveDirectory": (
                        f"gs://{LANDING_BUCKET}/archive/catalog/product/full/{{{{ ds.replace('-', '/') }}}}/"
                    ),
                    "errorDirectory": (
                        f"gs://{LANDING_BUCKET}/error/catalog/product/full/{{{{ ds.replace('-', '/') }}}}/"
                    ),
                    "loadType": "full",
                    "previousActiveCount": "150000",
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

    wait_for_full_done >> ingest_catalog_full >> compile_dataform >> run_dataform
