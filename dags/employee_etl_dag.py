from airflow import DAG
from airflow.providers.postgres.operators.postgres import PostgresOperator
from datetime import datetime

default_args = {
    "owner": "airflow",
    "start_date": datetime(2024, 1, 1),
}

with DAG(
    dag_id="employee_department_etl",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    tags=["postgres", "etl"],
) as dag:

    # 1️⃣ Fetch data (source)
    fetch_data = PostgresOperator(
        task_id="fetch_data",
        postgres_conn_id="postgres_local",
        sql="""
        SELECT e.emp_no, e.emp_name, d.dept_name
        FROM employee e
        JOIN department d
        ON e.dept_id = d.dept_id;
        """,
    )

    # 2️⃣ Process data (logical step)
    process_data = PostgresOperator(
        task_id="process_data",
        postgres_conn_id="postgres_local",
        sql="SELECT 1;",  # placeholder for transformation
    )

    # 3️⃣ Save data to target
    save_data = PostgresOperator(
        task_id="save_data",
        postgres_conn_id="postgres_local",
        sql="""
        INSERT INTO employee_details (emp_no, emp_name, dept_name)
        SELECT e.emp_no, e.emp_name, d.dept_name
        FROM employee e
        JOIN department d
        ON e.dept_id = d.dept_id
        ON CONFLICT (emp_no) DO NOTHING;
        """,
    )

    # Alternative combined task
    fetch_and_process_data = PostgresOperator(
        task_id="fetch_and_process_data",
        postgres_conn_id="postgres_local",
        sql="""
        SELECT e.emp_no, e.emp_name, d.dept_name
        FROM employee e
        JOIN department d
        ON e.dept_id = d.dept_id;
        """,
    )

    save_to_target_db = PostgresOperator(
        task_id="save_to_target_db",
        postgres_conn_id="postgres_local",
        sql="""
        INSERT INTO employee_details (emp_no, emp_name, dept_name)
        SELECT e.emp_no, e.emp_name, d.dept_name
        FROM employee e
        JOIN department d
        ON e.dept_id = d.dept_id
        ON CONFLICT (emp_no) DO NOTHING;
        """,
    )

    # DAG Dependencies
    fetch_data >> process_data >> save_data
    fetch_and_process_data >> save_to_target_db
