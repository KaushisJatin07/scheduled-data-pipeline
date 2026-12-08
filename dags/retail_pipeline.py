from datetime import timedelta
from pathlib import Path

import pendulum

from airflow.sdk import DAG, task, get_current_context
from airflow.providers.standard.operators.bash import BashOperator

BASE_DIR = Path(__file__).resolve().parent.parent
PYTHON = BASE_DIR / ".venv/bin/python"

with DAG(
    dag_id="retail_data_pipeline",
    start_date=pendulum.datetime(
        2026, 12, 1, tz="Asia/Kolkata"
    ),
    schedule="0 9 * * *",
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=1),
        "execution_timeout": timedelta(minutes=10)
    },
    tags=["retail", "pyspark"]
) as dag:

    @task
    def get_batch_date():
        context = get_current_context()
        run_time = context["dag_run"].run_after

        return pendulum.instance(run_time).in_timezone(
            "Asia/Kolkata"
        ).to_date_string()

    batch_date = get_batch_date()

    batch_template = (
        "{{ ti.xcom_pull(task_ids='get_batch_date') }}"
    )

    import_tasks = []

    for table in ["customers", "products", "orders"]:

        import_task = BashOperator(
            task_id=f"import_{table}",
            bash_command=(
                f'"{PYTHON}" '
                f'"{BASE_DIR}/scripts/import_data.py" '
                f'--batch-date "{batch_template}" '
                f'--table {table}'
            ),
            pool="import_pool"
        )

        batch_date >> import_task
        import_tasks.append(import_task)

    transform = BashOperator(
        task_id="spark_transformation",
        bash_command=(
            f'bash "{BASE_DIR}/scripts/run_transform.sh" '
            '"$BATCH_DATE" "$HOLD_SECONDS"'
        ),
        env={
            "BATCH_DATE": batch_template,
            "HOLD_SECONDS": (
                "{{ dag_run.conf.get('hold', 0) }}"
            )
        },
        append_env=True
    )

    import_tasks >> transform
