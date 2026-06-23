# Import the libraries we need
import os
import json
import http.client
import pandas as pd
from sqlalchemy import URL, create_engine
from dotenv import load_dotenv
from airflow.decorators import dag, task
from datetime import datetime, timedelta

# Load environment variables from .env file
load_dotenv()

# Function to connect to our PostgreSQL database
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

# Define our DAG using the TaskFlow API
@dag(
    dag_id="taskflow_api_etl",
    start_date=datetime(2026, 6, 21),
    schedule=timedelta(minutes=5), # Run every 5 minutes
    catchup=False,
    description="ETL using TaskFlow API + XCom"
)
def gas_price_etl():
    
    # Task to get data from the API
    @task
    def extract_data():
        conn = http.client.HTTPSConnection("api.collectapi.com")
        headers = {
            "content-type": "application/json",
            "authorization": f"apikey {os.getenv('COLLECT_API_KEY')}"
        }
        # Get Washington gas prices
        conn.request("GET", "/gasPrice/stateUsaPrice?state=WA", headers=headers)

        res = conn.getresponse()
        raw = res.read().decode("utf-8")

        # Return it as JSON
        return json.loads(raw)

    # Task to clean up our data
    @task
    def transform_data(json_data):
        cities = json_data["result"]["cities"]
        df = pd.DataFrame(cities)
        
        # Rename columns to make them easier to read
        df.rename(
            columns={
                "midGrade": "mid_grade",
                "name": "city_name"
            },
            inplace=True
        )
        
        # Drop the lowername column because we don't need it
        df.drop(columns=['lowername'], inplace=True)

        return df.to_dict(orient="records")
 
    # Task to save the data into our database
    @task
    def load_data(records):
        df = pd.DataFrame(records)
        engine = connect_db()

        # Save to airflow_gas_prices table, replace if it already exists
        df.to_sql(
            "airflow_gas_prices",
            engine,
            if_exists="replace",
            index=False
        )

        return f"Loaded {len(df)} rows"

    # Set up how the tasks run
    raw = extract_data()
    transformed = transform_data(raw)
    load_data(transformed)

# Run the DAG
gas_price_etl()