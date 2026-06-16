from airflow.utils.edgemodifier import Label
from datetime import datetime, timedelta
from textwrap import dedent
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow import DAG
import psycopg2
import pandas as pd
import os
import shutil
import sqlite3
from airflow.providers.postgres.hooks.postgres import PostgresHook


def connect_db_postgres():
    hook = PostgresHook(postgres_conn_id="db")
    conn = hook.get_conn()
    return conn


def extract_postgres():
    conn = connect_db_postgres()
    df = pd.read_sql("select * from orders", conn)
    os.makedirs("/opt/airflow/data/orders/", exist_ok=True)
    df.to_csv(
        "/opt/airflow/data/orders/extracted_from_northwind_orders.csv",
        index=False,
    )
    conn.close()


def connect_db_sqlite():
    conn = sqlite3.connect("/opt/airflow/data/northwind.db")
    return conn


def load_postgres_data_to_db():
    conn = connect_db_sqlite()
    df = pd.read_csv("/opt/airflow/data/orders/extracted_from_northwind_orders.csv")
    df.to_sql("orders", conn, if_exists="replace", index=False)
    conn.close()


def load_csv_data_to_db():
    conn = connect_db_sqlite()
    df = pd.read_csv("/opt/airflow/data/order_details.csv")
    df.to_sql("order_details", conn, if_exists="replace", index=False)
    conn.close()


def run_sales_query():
    conn = connect_db_sqlite()
    df = pd.read_sql(
        """
                        SELECT t1.order_date as date, sum(t2.unit_price * t2.quantity * (1 - t2.discount)) as total_sales
                        FROM orders as t1, order_details as t2
                        WHERE t1.order_id = t2.order_id
                        GROUP BY t1.order_date
                    """,
        conn,
    )
    df.to_csv("/opt/airflow/output/final_output.txt")


# These args will get passed on to each operator
# You can override them on a per-task basis during operator initialization
default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "email": ["airflow@example.com"],
    "email_on_failure": True,
    "email_on_retry": True,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


with DAG(
    "NorthwindELT",
    default_args=default_args,
    description="A ELT dag for the Northwind ECommerceData",
    schedule=timedelta(days=1),
    start_date=datetime(2021, 1, 1),
    catchup=False,
    tags=["example"],
) as dag:
    dag.doc_md = """
        ELT Diária do banco de dados de ecommerce Northwind,
        começando em 2022-02-07.
    """

    extract_postgres_task = PythonOperator(
        task_id="extract_postgres",
        python_callable=extract_postgres,
    )

    load_postgres_data_to_db_task = PythonOperator(
        task_id="load_postgres",
        python_callable=load_postgres_data_to_db,
    )

    load_csv_data_to_db_task = PythonOperator(
        task_id="load_csv",
        python_callable=load_csv_data_to_db,
    )

    extract_postgres_task >> load_postgres_data_to_db_task
    extract_postgres_task >> load_csv_data_to_db_task

    run_sales_query_task = PythonOperator(
        task_id="run_sales_query_task",
        python_callable=run_sales_query,
    )

    (
        extract_postgres_task
        >> load_postgres_data_to_db_task
        >> Label("Resultado Consolidado")
        >> run_sales_query_task
    )
    load_csv_data_to_db_task >> Label("Resultado Consolidado") >> run_sales_query_task
