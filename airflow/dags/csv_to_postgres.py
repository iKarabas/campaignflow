"""
Simple CSV to PostgreSQL Ingestion DAG

Reads CSV files and loads them into PostgreSQL tables with automatic file detection
and appropriate upsert strategies per data type.

Usage:
airflow dags trigger csv_to_postgres_dag --conf '{"data_type": "raw_costs"}'
"""

import logging
import os
import pandas as pd
import glob
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago
from airflow.models.param import Param
import sys

sys.path.append("/opt/airflow/project")
from infra.connections_postgres import PostgresDataLoader

POSTGRES_CONNECTION = {
    "host": os.getenv("POSTGRES_HOST"),
    "port": int(os.getenv("POSTGRES_PORT")),
    "database": os.getenv("POSTGRES_DB"), 
    "user": os.getenv("POSTGRES_USER"),
    "password": os.getenv("POSTGRES_PASSWORD")
}

DATA_BASE_PATH = "/opt/airflow/project/data"
DEFINITIONS_PATH = "/opt/airflow/project/metadata"

FILE_PATTERNS = {
    "raw_costs": "*raw_costs*.csv",
    "exchange_rates": "*exchange_rates*.csv", 
    "account_info": "*account_info*.csv"
}

default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "start_date": days_ago(1),
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

dag = DAG(
    "csv_to_postgres_dag",
    default_args=default_args,
    description="Simple CSV to PostgreSQL ingestion pipeline",
    schedule_interval=None,
    catchup=False,
    max_active_runs=3,
    tags=["etl", "csv-ingestion", "postgresql"],
    params={
        "data_type": Param(
            default="raw_costs",
            type="string",
            enum=["raw_costs", "exchange_rates", "account_info"],
            description="Type of data to process"
        ),
        "source_file": Param(
            default=None,
            type=["null", "string"],
            description="Optional: Specific file path (leave empty for auto-detection)"
        )
    }
)

def get_dag_config(**context):
    """Get DAG configuration from trigger"""
    dag_run = context.get("dag_run")
    
    if dag_run and hasattr(dag_run, 'conf') and dag_run.conf:
        data_type = dag_run.conf.get("data_type")
        source_file = dag_run.conf.get("source_file")
    else:
        data_type = "raw_costs"
        source_file = ""
    
    if not data_type:
        raise ValueError("Missing data_type in configuration")
    
    config = {
        "data_type": data_type,
        "source_file": source_file if source_file else None,
        "schema": "marketing"
    }
    
    logging.info(f"DAG config: {config}")
    return config

def find_csv_file(**context):
    """Find CSV file to process"""
    config = context["task_instance"].xcom_pull(task_ids="get_config")
    data_type = config["data_type"]
    source_file = config.get("source_file")
    
    if source_file and os.path.exists(source_file):
        logging.info(f"Using specified file: {source_file}")
        return source_file
    
    if data_type not in FILE_PATTERNS:
        raise ValueError(f"Unknown data_type: {data_type}")
    
    pattern = FILE_PATTERNS[data_type]
    search_path = f"{DATA_BASE_PATH}/{pattern}"
    csv_files = glob.glob(search_path)
    
    if not csv_files:
        raise FileNotFoundError(f"No files found matching pattern: {search_path}")
    
    latest_file = max(csv_files, key=os.path.getctime)
    logging.info(f"Auto-detected file: {latest_file}")
    return latest_file

def setup_database(**context):
    """Create schema and table"""
    config = context["task_instance"].xcom_pull(task_ids="get_config")
    data_type = config["data_type"]
    schema = config["schema"]
    
    db_loader = PostgresDataLoader(**POSTGRES_CONNECTION)
    
    try:
        db_loader.create_schema_if_not_exists(schema)
        
        sql_file = f"{DEFINITIONS_PATH}/{data_type}.sql"
        if os.path.exists(sql_file):
            db_loader.execute_sql_file(sql_file)
            logging.info(f"Executed SQL: {sql_file}")
        else:
            logging.warning(f"No SQL file found: {sql_file}")
        
    finally:
        db_loader.close()

def load_csv(**context):
    """Load CSV into PostgreSQL in batches with appropriate handling per data type"""
    config = context["task_instance"].xcom_pull(task_ids="get_config")
    source_file = context["task_instance"].xcom_pull(task_ids="find_file")
    
    data_type = config["data_type"]
    schema = config["schema"]
    chunk_size = 10000
    
    db_loader = PostgresDataLoader(**POSTGRES_CONNECTION)
    total_rows = 0
    
    try:
        for chunk_num, df_chunk in enumerate(pd.read_csv(source_file, chunksize=chunk_size)):
            logging.info(f"Processing chunk {chunk_num + 1}: {len(df_chunk)} rows")
            
            df_chunk["created_at"] = datetime.now()
            df_chunk.columns = df_chunk.columns.str.lower()
            
            if data_type == "raw_costs":
                df_chunk = df_chunk.sort_values('last_extracted_at', ascending=False)
                df_chunk = df_chunk.groupby(['segments_date', 'customer_id', 'campaign_id']).first().reset_index()
                
                rows_inserted = db_loader.bulk_upsert(
                    df=df_chunk,
                    table_name=data_type,
                    primary_key_cols=["segments_date", "customer_id", "campaign_id"],
                    schema=schema,
                    update_condition=f"EXCLUDED.last_extracted_at > {data_type}.last_extracted_at"
                )
                
            elif data_type == "account_info":
                rows_inserted = db_loader.bulk_upsert(
                    df=df_chunk,
                    table_name=data_type,
                    primary_key_cols=["account_id"],
                    schema=schema
                )
                
            elif data_type == "exchange_rates":
                rows_inserted = db_loader.bulk_upsert(
                    df=df_chunk,
                    table_name=data_type,
                    primary_key_cols=["currency", "base", "valid_from"],
                    schema=schema
                )
                
            else:
                rows_inserted = db_loader.bulk_insert_dataframe(
                    df=df_chunk,
                    table_name=data_type,
                    schema=schema,
                    if_exists="append"
                )
            
            total_rows += rows_inserted
            logging.info(f"Processed chunk {chunk_num + 1}: {rows_inserted} rows")
        
        logging.info(f"Total loaded: {total_rows} rows into {schema}.{data_type}")
        
        return {
            "rows_loaded": total_rows,
            "source_file": source_file
        }
        
    finally:
        db_loader.close()

def log_summary(**context):
    """Log completion summary"""
    config = context["task_instance"].xcom_pull(task_ids="get_config")
    load_result = context["task_instance"].xcom_pull(task_ids="load_data")
    
    summary = {
        "data_type": config["data_type"],
        "rows_loaded": load_result["rows_loaded"],
        "source_file": load_result["source_file"],
        "completed_at": datetime.now().isoformat()
    }
    
    logging.info(f"Pipeline completed: {summary}")
    return summary

get_config_task = PythonOperator(
    task_id="get_config",
    python_callable=get_dag_config,
    dag=dag,
)

find_file_task = PythonOperator(
    task_id="find_file",
    python_callable=find_csv_file,
    dag=dag,
)

setup_db_task = PythonOperator(
    task_id="setup_database",
    python_callable=setup_database,
    dag=dag,
)

load_data_task = PythonOperator(
    task_id="load_data",
    python_callable=load_csv,
    dag=dag,
)

log_summary_task = PythonOperator(
    task_id="log_summary",
    python_callable=log_summary,
    dag=dag,
)

get_config_task >> [find_file_task, setup_db_task] >> load_data_task >> log_summary_task