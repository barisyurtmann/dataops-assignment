from datetime import datetime

from airflow.sdk import DAG
from airflow.providers.ssh.operators.ssh import SSHOperator

REPO_URL = "https://github.com/barisyurtmann/dataops-assignment.git"

with DAG(
    dag_id="dataops_clean_transactions",
    start_date=datetime(2026, 12, 1),
    schedule="*/5 * * * *",
    catchup=False,
) as dag:

    t1 = SSHOperator(
        task_id="get_code_from_main",
        ssh_conn_id="spark_client_ssh",
        command=f"rm -rf ~/dataops-assignment && git clone --branch main {REPO_URL} ~/dataops-assignment",
        cmd_timeout=60,
    )

    t2 = SSHOperator(
        task_id="clean_and_load",
        ssh_conn_id="spark_client_ssh",
        command="python3 ~/dataops-assignment/app/clean_transactions.py",
        cmd_timeout=60,
    )

    t1 >> t2
