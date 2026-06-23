# Airflow Weekend Project Overview

This document explains what each file in this repository does, matching the requirements of your three Airflow weekend projects.

### 1. `gas_prices_script.py`
**What it does:** This is the standalone Python script (based on your `test0.ipynb` work from last week). It connects to the API to get Washington gas prices, transforms the data into a pandas DataFrame, and loads it into your PostgreSQL database. 
**Project Relation:** This script is executed by the Airflow DAG in Project 1.

### 2. `dag_run_script.py`
**What it does:** This is the Airflow DAG for **Project 1**. It uses a `BashOperator` to run the `gas_prices_script.py` file on a schedule. It demonstrates how Airflow can be used to simply trigger and schedule existing Python scripts.

### 3. `dag_plus_xcomms.py`
**What it does:** This is the Airflow DAG for **Project 2**. Instead of running a single script, it breaks the ETL process down into three separate Airflow tasks using the `PythonOperator`:
- **Extract:** Gets the data from the API.
- **Transform:** Cleans the data.
- **Load:** Inserts the data into PostgreSQL.

It uses **XCom** (`ti.xcom_push` and `ti.xcom_pull`) to pass the data between these separate tasks.

### 4. `dag_taskflow_api.py`
**What it does:** This is the Airflow DAG for **Project 3**. It is a refactored version of Project 2. Instead of using the traditional `PythonOperator` and manually pushing/pulling XComs, it uses Airflow's modern **TaskFlow API**. By using the `@dag` and `@task` decorators, the code looks much cleaner and handles passing data between tasks automatically just by returning values from the functions.

### 5. `airflow_article.md`
**What it does:** This is the brief, human-readable article about Apache Airflow intended to be posted on Dev.to. It explains what Airflow is, what problem it solves, and its key benefits in simple language.

### 6. `test0.ipynb`
**What it does:** This is your original Jupyter Notebook used for testing and developing the Python code. It contains the raw logic that was later converted into the clean `gas_prices_script.py`.
