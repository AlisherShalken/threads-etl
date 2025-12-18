from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago
from datetime import timedelta
import subprocess


default_args = {
    "owner": "data-engineering",
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
}


def run_fetch_script():
    subprocess.run(
        ["python", "/opt/airflow/threads_etl/fetch_threads.py"],
        check=True
    )


with DAG(
    dag_id="threads_full_reload",
    default_args=default_args,
    description="Full reload Threads posts into ClickHouse",
    schedule_interval="@daily",
    start_date=days_ago(1),
    catchup=False,
    tags=["threads", "clickhouse", "full_reload"],
) as dag:

    truncate_raw_tables = BashOperator(
        task_id="truncate_raw_tables",
        bash_command="""
        docker exec clickhouse clickhouse-client \
        --query="TRUNCATE TABLE stg_threads.threads_posts_raw"
        """
    )

    fetch_posts_from_api = PythonOperator(
        task_id="fetch_posts_from_api",
        python_callable=run_fetch_script
    )

    parse_raw_to_dm = BashOperator(
        task_id="parse_raw_to_dm",
        bash_command="""
        docker exec clickhouse clickhouse-client \
        --query="
        INSERT INTO dm_threads.threads_posts_dedup
        SELECT * FROM dm_threads.threads_posts
        "
        """
    )

    dq_checks = BashOperator(
        task_id="dq_checks",
        bash_command="""
        docker exec clickhouse clickhouse-client --query="
        SELECT
            count(*) > 0 AS rows_gt_zero,
            countIf(username IS NULL) = 0 AS username_not_null,
            countIf(post_url IS NULL) = 0 AS post_url_not_null,
            countIf(post_created_at IS NULL) = 0 AS created_at_parsed
        FROM dm_threads.threads_posts_dedup
        "
        "
        """
    )

    truncate_raw_tables >> fetch_posts_from_api >> parse_raw_to_dm >> dq_checks
