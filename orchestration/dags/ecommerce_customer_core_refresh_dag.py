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

with DAG(
    dag_id="ecommerce_customer_core_refresh_dag",
    description="15-min Dataform merge of streamed e-commerce customer events into core & datamart + propagation",
    schedule="*/15 * * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "data-platform",
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
    },
    tags=["customer", "ecommerce_customer", "core"],
) as dag:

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
                "included_tags": ["ecommerce_customer", "core", "datamart"],
                "transitive_dependencies_included": True,
            },
        },
    )

    propagate_customer = DataflowStartFlexTemplateOperator(
        task_id="propagate_customer",
        project_id=PROJECT_ID,
        location=REGION,
        body={
            "launchParameter": {
                "jobName": "customer-ecommerce-propagation-{{ ts_nodash }}",
                "containerSpecGcsPath": f"gs://{DATAFLOW_BUCKET}/templates/customer-propagation.json",
                "parameters": {
                    "targetProject": PROJECT_ID,
                    "updatedSince": "{{ data_interval_start.isoformat() }}",
                    "outputTopic": f"projects/{PROJECT_ID}/topics/customer-updated-events-{ENV}",
                },
            }
        },
        wait_until_finished=True,
    )

    compile_dataform >> run_dataform >> propagate_customer
