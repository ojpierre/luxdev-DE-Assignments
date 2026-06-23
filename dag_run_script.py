# Import the libraries we need
from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

# Define the DAG settings
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2026, 6, 21),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Create the DAG
with DAG(
    dag_id="run_existing_script_dag",
    default_args=default_args,
    schedule_interval=timedelta(days=1), # Run every day
    catchup=False,
    description="Project 1: Runs an existing Python script"
) as dag:

    # Use the BashOperator to run our Python script
    # Make sure the path matches where the script is saved on your Airflow server
    run_script_task = BashOperator(
        task_id="run_gas_prices_script",
        # We run the python script using a bash command
        bash_command="python /opt/airflow/dags/gas_prices_script.py" 
    )

    # Since we only have one task, we just call it
    run_script_task
