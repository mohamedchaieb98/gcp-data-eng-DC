from pathlib import Path
from airflow.models import DagBag

DAGS_DIR = str(Path(__file__).resolve().parent.parent / "dags")


def test_dags_load_without_errors():
    dag_bag = DagBag(dag_folder=DAGS_DIR, include_examples=False)
    assert dag_bag.import_errors == {}, f"DAG import errors: {dag_bag.import_errors}"
    assert set(dag_bag.dag_ids) >= {
        "catalog_product_daily",
        "catalog_product_weekly_full",
        "pricing_ingestion_dag",
        "ecommerce_core_refresh_dag",
        "crm_customer_daily",
        "crm_customer_weekly_full",
        "ecommerce_customer_core_refresh_dag",
    }


def test_all_dags_have_catchup_disabled_and_retries():
    dag_bag = DagBag(dag_folder=DAGS_DIR, include_examples=False)
    for dag_id, dag in dag_bag.dags.items():
        assert dag.catchup is False, f"{dag_id} must set catchup=False"
        assert dag.default_args.get("retries", 0) >= 1, f"{dag_id} must configure retries"


def test_catalog_daily_dependencies():
    dag_bag = DagBag(dag_folder=DAGS_DIR, include_examples=False)
    dag = dag_bag.get_dag("catalog_product_daily")
    assert dag is not None
    expected_order = [
        ("wait_for_done_file", "ingest_catalog"),
        ("ingest_catalog", "compile_dataform"),
        ("compile_dataform", "run_dataform"),
        ("run_dataform", "propagate_product"),
    ]
    for upstream, downstream in expected_order:
        assert downstream in dag.get_task(upstream).downstream_task_ids
