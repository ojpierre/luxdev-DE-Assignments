# Import all required libraries
import requests
import http.client
import os
import json
import pandas as pd
from dotenv import load_dotenv
from sqlalchemy import create_engine, URL
import logging

# Load environment variables
load_dotenv()

# Setup logging to print out updates
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

def connect_db():
    # Setup our database connection URL
    DB_URL = URL.create(
        drivername="postgresql+psycopg2",
        database=os.getenv("DB_NAME"),
        username=os.getenv("DB_USER"),
        password=os.getenv("DB_PASSWORD"),
        host=os.getenv("DB_HOST"),
        port=18475
    )
    try:
        # Create our engine
        engine = create_engine(DB_URL)
        logger.info(f"Connected to DB Successfully! Engine details: {engine}")
        return engine
    except Exception as e:
        logger.error(f"Error connecting to DB. {e}")
        return None

def get_data():
    # Make a connection to the API
    conn = http.client.HTTPSConnection("api.collectapi.com")
    API_KEY = os.getenv('COLLECT_API_KEY')

    # Add API key to headers
    headers = {
        'content-type': "application/json",
        'authorization': f"apikey {API_KEY}"
    }

    # Make the GET request to get Washington prices
    conn.request("GET", "/gasPrice/stateUsaPrice?state=WA", headers=headers)
    res = conn.getresponse()
    data = res.read()
    
    # Decode and parse JSON
    decoded_data = data.decode("utf-8")
    json_data = json.loads(decoded_data)
    
    return json_data

def run_etl():
    logger.info("Starting extraction...")
    # Step 1: Get data
    data = get_data()
    cities_data = data['result']['cities']

    logger.info("Starting transformation...")
    # Step 2: Transform data into dataframe
    df = pd.DataFrame(cities_data)
    
    # Rename and drop columns just like in the notebook
    df.rename(columns={'midGrade': 'mid_grade', 'name': 'city_name'}, inplace=True)
    df.drop(columns=['lowername'], inplace=True)

    logger.info("Starting load phase...")
    # Step 3: Load into the database
    engine = connect_db()
    try:
        if engine:
            df.to_sql('airflow_gas_prices', engine, if_exists='replace', index=False)
            logger.info(f"Data uploaded to DB. Inserted {len(df)} to the table.")
        else:
            logger.warning("Failed to upload data to DB because engine was None.")
    except Exception as e:
        logger.error(f"Error with insertion process. {e}")

# Run everything when the script executes
if __name__ == "__main__":
    run_etl()
