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
    dag_id="crm_customer_weekly_full",
    description="Weekly full CRM customer load (Sunday 02:30 UTC) for resync and soft deletes",
    schedule="30 2 * * 0",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "data-platform",
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
        "sla": timedelta(hours=4),
    },
    tags=["customer", "crm", "full"],
) as dag:

    wait_for_full_done = GCSObjectsWithPrefixExistenceSensor(
        task_id="wait_for_full_done",
        bucket=LANDING_BUCKET,
        prefix="customer/crm/full/{{ ds.replace('-', '/') }}/customer_full_",
        mode="reschedule",
        poke_interval=60,
        timeout=4 * 3600,
    )

    ingest_crm_full = DataflowStartFlexTemplateOperator(
        task_id="ingest_crm_full",
        project_id=PROJECT_ID,
        location=REGION,
        body={
            "launchParameter": {
                "jobName": "crm-customer-full-{{ ds_nodash }}",
                "containerSpecGcsPath": f"gs://{DATAFLOW_BUCKET}/templates/crm-customer-ingestion.json",
                "parameters": {
                    "targetProject": PROJECT_ID,
                    "rawTable": "raw.crm_customer",
                    "inputDirectory": (
                        f"gs://{LANDING_BUCKET}/customer/crm/full/{{{{ ds.replace('-', '/') }}}}/"
                    ),
                    "archiveDirectory": (
                        f"gs://{LANDING_BUCKET}/archive/customer/crm/full/{{{{ ds.replace('-', '/') }}}}/"
                    ),
                    "errorDirectory": (
                        f"gs://{LANDING_BUCKET}/error/customer/crm/full/{{{{ ds.replace('-', '/') }}}}/"
                    ),
                    "loadType": "full",
                    "previousActiveCount": "3000000",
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
                "included_tags": ["customer", "crm", "core", "datamart"],
                "transitive_dependencies_included": True,
            },
        },
    )

    wait_for_full_done >> ingest_crm_full >> compile_dataform >> run_dataform
