# Import all the needed libraries
import os
import json
import http.client
import pandas as pd
from sqlalchemy import URL, create_engine
from dotenv import load_dotenv
from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from datetime import datetime, timedelta

# Load our env variables
load_dotenv()

# Helper function to connect to PostgreSQL
def connect_db():
    DB_URL = URL.create(
        drivername="postgresql+psycopg2",
        database=os.getenv("DB_NAME"),
        username=os.getenv("DB_USER"),
        password=os.getenv("DB_PASSWORD"),
        host=os.getenv("DB_HOST"),
        port=18475
    )
    return create_engine(DB_URL)

# Step 1: Extract data from the API
def extract_data(ti):
    conn = http.client.HTTPSConnection("api.collectapi.com")

    # Set up our API key in headers
    headers = {
        "content-type": "application/json",
        "authorization": f"apikey {os.getenv('COLLECT_API_KEY')}"
    }

    # Fetch gas prices for Washington (WA)
    conn.request("GET", "/gasPrice/stateUsaPrice?state=WA", headers=headers)

    res = conn.getresponse()
    raw = res.read().decode("utf-8")
    json_data = json.loads(raw)

    # Push the raw data to XCom so the next task can use it
    ti.xcom_push(key="raw_data", value=json_data)

    return "Extracted successfully"

# Step 2: Transform the data to the format we want
def transform_data(ti):
    # Pull the raw data from the extract task
    json_data = ti.xcom_pull(task_ids="extract_data", key="raw_data")
    cities = json_data["result"]["cities"]
    df = pd.DataFrame(cities)

    # Rename some columns to look better
    df.rename(
        columns={
            "midGrade": "mid_grade",
            "name": "city_name"
        },
        inplace=True
    )

    # Remove lowername column, we won't need it
    df.drop(columns=['lowername'], inplace=True)
    transformed = df.to_dict(orient="records")

    # Push the transformed data to XCom
    ti.xcom_push(key="transformed_data", value=transformed)

    return "Transformation complete"

# Step 3: Load the data into the database
def load_data(ti):
    # Pull our clean data from the transform task
    data = ti.xcom_pull(task_ids="transform_data", key="transformed_data")
    df = pd.DataFrame(data)
    engine = connect_db()

    # Insert into airflow_gas_prices table
    df.to_sql(
        "airflow_gas_prices",
        engine,
        if_exists="replace",
        index=False
    )

    return f"Loaded {len(df)} rows into DB"

# Set up the DAG
with DAG(
    dag_id="xcomm_etl",
    start_date=datetime(2026, 6, 21),
    schedule=timedelta(minutes=5), # Run every 5 minutes
    catchup=False,
    description="ETL using XCom between tasks"
) as dag:

    # Define our 3 tasks
    extract = PythonOperator(
        task_id="extract_data",
        python_callable=extract_data
    )

    transform = PythonOperator(
        task_id="transform_data",
        python_callable=transform_data
    )

    load = PythonOperator(
        task_id="load_data_db",
        python_callable=load_data
    )

    # Set the order: extract -> transform -> load
    extract >> transform >> load