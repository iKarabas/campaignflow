"""
Marketing Data Aggregation DAG

Transforms raw marketing data into business-ready metrics:
- Deduplicates raw costs (latest extraction wins)
- Converts spend to EUR using exchange rates
- Aggregates by country, brand, and channel
- Outputs daily spend summary

Usage:
airflow dags trigger marketing_aggregation_dag --conf '{"process_date": "2025-01-29"}'
"""

import logging
import pandas as pd
import pycountry
import re
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago
from airflow.models.param import Param
import sys
import os

sys.path.append("/opt/airflow/project")
from infra.connections_postgres import PostgresDataLoader

POSTGRES_CONNECTION = {
    "host": os.getenv("POSTGRES_HOST"),
    "port": int(os.getenv("POSTGRES_PORT")),
    "database": os.getenv("POSTGRES_DB"), 
    "user": os.getenv("POSTGRES_USER"),
    "password": os.getenv("POSTGRES_PASSWORD")
}

SCHEMA = "marketing"
DEFINITIONS_PATH = "/opt/airflow/project/metadata"
CHUNK_SIZE = int(os.getenv("PROCESSING_CHUNK_SIZE", 1000))

default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "start_date": days_ago(1),
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

def extract_countries_with_pycountry(text):
    """Extract countries using pycountry"""
    if not text:
        return []
    
    found = []
    
    try:
        country = pycountry.countries.lookup(text.strip())
        return [country.name.lower()]
    except LookupError:
        pass
    
    words = re.findall(r'\b[A-Za-z]{2,}\b', text)
    
    for word in words:
        try:
            country = pycountry.countries.lookup(word)
            found.append(country.name.lower())
        except LookupError:
            pass
    
    text_lower = text.lower()
    multi_word_countries = [
        ('united states', 'united states'),
        ('united kingdom', 'united kingdom'),
        ('south korea', 'south korea'),
        ('north korea', 'north korea'),
        ('new zealand', 'new zealand'),
        ('costa rica', 'costa rica'),
        ('south africa', 'south africa')
    ]
    
    for pattern, country_name in multi_word_countries:
        if pattern in text_lower:
            found.append(country_name)
    
    return list(dict.fromkeys(found))

def extract_account_country_from_domain(domain):
    """Extract country from domain field"""
    if not domain:
        return "unknown"
    
    domain_to_country = {
        'de': 'germany',
        'br': 'brazil', 
        'hu': 'hungary',
        'us_es': 'united states',
        'com': 'international'
    }
    
    dict_result = domain_to_country.get(domain.lower(), None)
    if dict_result:
        return dict_result
    
    countries = extract_countries_with_pycountry(domain)
    return countries[0] if countries else 'unknown'

def extract_campaign_countries_from_name(campaign_names_string):
    """Extract countries from concatenated campaign names"""
    if not campaign_names_string:
        return "unknown"
    
    all_countries = set()
    campaign_names = campaign_names_string.split('|')
    
    for campaign_name in campaign_names:
        if campaign_name.strip():
            countries = extract_countries_with_pycountry(campaign_name.strip())
            if countries:
                all_countries.update(countries)
    
    all_countries = {c for c in all_countries if c and c != 'unknown'}
    return '; '.join(sorted(all_countries)) if all_countries else 'unknown'

def log_pipeline_success(context):
    """Log successful pipeline completion"""
    try:
        dag_run = context['dag_run']
        process_task_instance = dag_run.get_task_instance('process_data')
        config_task_instance = dag_run.get_task_instance('get_config')
        
        process_result = process_task_instance.xcom_pull() if process_task_instance else None
        config_result = config_task_instance.xcom_pull() if config_task_instance else None
        
        records_processed = process_result.get("rows_processed", 0) if process_result else 0
        process_date = config_result.get("process_date") if config_result else None
    except:
        records_processed = 0
        process_date = None
    
    db_loader = PostgresDataLoader(**POSTGRES_CONNECTION)
    try:
        db_loader.execute_sql("""
            INSERT INTO marketing.pipeline_runs 
            (pipeline_name, run_timestamp, status, last_processed_until, records_processed)
            VALUES (%s, %s, %s, %s, %s)
        """, (
            'aggregation_dag', 
            datetime.now(), 
            'success',
            datetime.now() if not process_date else process_date,
            records_processed
        ))
    finally:
        db_loader.close()

def log_pipeline_failure(context):
    """Log failed pipeline run"""
    try:
        dag_run = context['dag_run']
        process_task_instance = dag_run.get_task_instance('process_data')
        process_result = process_task_instance.xcom_pull() if process_task_instance else None
        records_processed = process_result.get("rows_processed", 0) if process_result else 0
    except:
        records_processed = 0
    
    db_loader = PostgresDataLoader(**POSTGRES_CONNECTION)
    try:
        db_loader.execute_sql("""
            INSERT INTO marketing.pipeline_runs 
            (pipeline_name, run_timestamp, status, last_processed_until, records_processed)
            VALUES (%s, %s, %s, %s, %s)
        """, (
            'aggregation_dag', 
            datetime.now(), 
            'failure',
            None,
            records_processed
        ))
    finally:
        db_loader.close()

dag = DAG(
    "marketing_aggregation_dag",
    default_args=default_args,
    description="Transform raw marketing data into aggregated spend metrics",
    schedule_interval=None,
    catchup=False,
    max_active_runs=1,
    tags=["etl", "marketing-transformation", "aggregation"],
    on_success_callback=log_pipeline_success,
    on_failure_callback=log_pipeline_failure,
    params={
        "process_date": Param(
            default=None,
            type=["null", "string"],
            description="Date to process (YYYY-MM-DD)"
        )
    }
)

def get_last_successful_run(**context):
    """Get last successful aggregation run timestamp"""
    db_loader = PostgresDataLoader(**POSTGRES_CONNECTION)
    
    try:
        table_exists_sql = """
        SELECT EXISTS (
            SELECT FROM information_schema.tables 
            WHERE table_schema = 'marketing' 
            AND table_name = 'pipeline_runs'
        );
        """
        
        table_exists = db_loader.fetch_one(table_exists_sql)['exists']
        
        if not table_exists:
            sql_file = f"{DEFINITIONS_PATH}/pipeline_runs.sql"
            if os.path.exists(sql_file):
                db_loader.execute_sql_file(sql_file)
                logging.info(f"Created pipeline_runs table from {sql_file}")
            return None
        
        sql = """
        SELECT last_processed_until 
        FROM marketing.pipeline_runs 
        WHERE pipeline_name = 'aggregation_dag' AND status = 'success'
        ORDER BY run_timestamp DESC LIMIT 1
        """
        result = db_loader.fetch_one(sql)
        return result['last_processed_until'] if result else None
        
    finally:
        db_loader.close()
        
def get_dag_config(**context):
    """Get DAG configuration from trigger"""
    dag_run = context.get("dag_run")
    
    if dag_run and hasattr(dag_run, 'conf') and dag_run.conf:
        process_date = dag_run.conf.get("process_date")
    else:
        process_date = None
        
    config = {"process_date": process_date}
    logging.info(f"Processing config: {config}")
    return config

def setup_output_table(**context):
    """Create the daily spend summary table"""
    db_loader = PostgresDataLoader(**POSTGRES_CONNECTION)
    
    try:
        db_loader.create_schema_if_not_exists(SCHEMA)
        
        sql_file = f"{DEFINITIONS_PATH}/daily_spend_summary.sql"
        if os.path.exists(sql_file):
            db_loader.execute_sql_file(sql_file)
            logging.info(f"Executed SQL definition: {sql_file}")
        else:
            raise FileNotFoundError(f"Missing SQL definition: {sql_file}")
        
    finally:
        db_loader.close()

def process_and_aggregate(**context):
    """Transform and aggregate data with SQL-level aggregation"""
    config = context["task_instance"].xcom_pull(task_ids="get_config")
    last_processed = context["task_instance"].xcom_pull(task_ids="get_last_run")
    process_date = config.get("process_date")
    
    db_loader = PostgresDataLoader(**POSTGRES_CONNECTION)
    
    try:
        # Priority: manual date > incremental > full scan
        if process_date:
            # Manual override - process specific date
            date_filter = "AND segments_date = %s"
            sql_params = (process_date,)
            logging.info(f"Processing manual date: {process_date}")
        elif last_processed:
            # Incremental: only process dates with new data since last run
            date_filter = """
            AND segments_date IN (
                SELECT DISTINCT segments_date 
                FROM marketing.raw_costs 
                WHERE created_at > %s
            )
            """
            sql_params = (last_processed,)
            logging.info(f"Processing incrementally since {last_processed}")
        else:
            # Full scan: no filter (first run ever)
            date_filter = ""
            sql_params = ()
            logging.info("Processing all data (no previous run found)")

        missing_rates_sql = f"""
        WITH deduplicated_costs AS (
            SELECT 
                segments_date,
                customer_id,
                ROW_NUMBER() OVER (
                    PARTITION BY segments_date, customer_id, campaign_id 
                    ORDER BY last_extracted_at DESC
                ) as rn
            FROM marketing.raw_costs
            WHERE 1=1 {date_filter}
        )
        SELECT DISTINCT ai.currency, dc.segments_date
        FROM deduplicated_costs dc
        LEFT JOIN marketing.account_info ai ON dc.customer_id = ai.account_id
        LEFT JOIN marketing.exchange_rates er ON (
            ai.currency = er.currency 
            AND er.base = 'EUR'
            AND dc.segments_date BETWEEN er.valid_from AND er.valid_to
        )
        WHERE dc.rn = 1 AND er.rate IS NULL AND ai.currency IS NOT NULL AND ai.currency != 'EUR'
        """

        missing_rates = db_loader.fetch_all(missing_rates_sql, sql_params)
        
        if missing_rates:
            missing_summary = {}
            for row in missing_rates:
                currency = row['currency']
                if currency not in missing_summary:
                    missing_summary[currency] = 0
                missing_summary[currency] += 1
            
            logging.warning(f"Missing exchange rates will exclude data: {missing_summary}")
            for currency, count in missing_summary.items():
                logging.warning(f"  {currency}: {count} dates without rates")
        else:
            logging.info("No missing exchange rates found")

        sql = f"""
        WITH deduplicated_costs AS (
            SELECT 
                segments_date,
                customer_id,
                campaign_id,
                campaign_name,
                metrics_cost_micros,
                ROW_NUMBER() OVER (
                    PARTITION BY segments_date, customer_id, campaign_id 
                    ORDER BY last_extracted_at DESC
                ) as rn
            FROM marketing.raw_costs
            WHERE 1=1 {date_filter}
        ),
        enriched_data AS (
            SELECT 
                dc.segments_date as report_date,
                dc.campaign_id,
                dc.campaign_name,
                dc.metrics_cost_micros,
                ai.brand,
                ai.channel_type,
                ai.domain,
                CASE 
                    WHEN ai.currency = 'EUR' THEN 1.0
                    ELSE er.rate
                END as exchange_rate,
                (dc.metrics_cost_micros::DECIMAL / 1000000) * 
                CASE 
                    WHEN ai.currency = 'EUR' THEN 1.0
                    ELSE er.rate
                END as spend_eur
            FROM deduplicated_costs dc
            LEFT JOIN marketing.account_info ai ON dc.customer_id = ai.account_id
            LEFT JOIN marketing.exchange_rates er ON (
                ai.currency = er.currency 
                AND er.base = 'EUR'
                AND dc.segments_date BETWEEN er.valid_from AND er.valid_to
            )
            WHERE dc.rn = 1 
            AND (ai.currency = 'EUR' OR er.rate IS NOT NULL)
        ),
        aggregated_data AS (
            SELECT 
                report_date,
                domain,
                COALESCE(brand, 'unknown') as brand,
                COALESCE(channel_type, 'unknown') as channel_type,
                SUM(spend_eur) as spend_eur,
                COUNT(DISTINCT campaign_id) as campaign_count,
                SUM(metrics_cost_micros) as total_cost_micros,
                STRING_AGG(DISTINCT campaign_name, '|') as all_campaign_names
            FROM enriched_data
            GROUP BY report_date, domain, brand, channel_type
        )
        SELECT 
            report_date,
            domain,
            brand,
            channel_type,
            spend_eur,
            campaign_count,
            total_cost_micros,
            all_campaign_names
        FROM aggregated_data
        ORDER BY report_date, spend_eur DESC
        """
        
        chunks_processed = 0
        total_rows = 0
        total_spend = 0
        
        for chunk_df in pd.read_sql(sql, db_loader.connection, params=sql_params, chunksize=CHUNK_SIZE):
            if chunk_df.empty:
                continue
                
            chunk_df['account_country'] = chunk_df['domain'].apply(extract_account_country_from_domain)
            chunk_df['campaign_countries'] = chunk_df['all_campaign_names'].apply(extract_campaign_countries_from_name)
            
            final_df = chunk_df[['report_date', 'account_country', 'brand', 'channel_type', 
                               'spend_eur', 'campaign_count', 'total_cost_micros', 'campaign_countries']].round(2)
            
            rows_inserted = db_loader.bulk_upsert(
                df=final_df,
                table_name="daily_spend_summary",
                primary_key_cols=['report_date', 'account_country', 'brand', 'channel_type'],
                schema=SCHEMA
            )
            
            chunks_processed += 1
            total_rows += len(chunk_df)
            total_spend += chunk_df['spend_eur'].sum()
            logging.info(f"Processed chunk {chunks_processed}: {len(chunk_df)} aggregated records, total spend: {chunk_df['spend_eur'].sum():.2f} EUR")
        
        if total_rows == 0:
            logging.warning("No data found to process")
            return {"rows_processed": 0, "chunks_processed": 0, "total_spend_eur": 0}
        
        logging.info(f"Processing completed: {total_rows} aggregated records, {total_spend:.2f} EUR total spend")
        
        return {
            "rows_processed": total_rows,
            "chunks_processed": chunks_processed,
            "total_spend_eur": round(total_spend, 2)
        }
        
    finally:
        db_loader.close()
        
def generate_summary(**context):
    """Generate final summary report"""
    config = context["task_instance"].xcom_pull(task_ids="get_config")
    process_result = context["task_instance"].xcom_pull(task_ids="process_data")
    process_date = config["process_date"]
    
    db_loader = PostgresDataLoader(**POSTGRES_CONNECTION)
    
    try:
        breakdown_sql = """
        SELECT account_country, brand, channel_type, spend_eur, campaign_count, campaign_countries
        FROM marketing.daily_spend_summary 
        WHERE report_date = %s
        ORDER BY spend_eur DESC
        """
        
        breakdown = db_loader.fetch_all(breakdown_sql, (process_date,))
        
        summary = {
            "process_date": process_date,
            "completed_at": datetime.now().isoformat(),
            "processing_result": process_result,
            "breakdown": breakdown
        }
        
        logging.info(f"Pipeline completed: {summary}")
        return summary
        
    finally:
        db_loader.close()

get_config_task = PythonOperator(
    task_id="get_config",
    python_callable=get_dag_config,
    dag=dag,
)

setup_table_task = PythonOperator(
    task_id="setup_table",
    python_callable=setup_output_table,
    dag=dag,
)

get_last_run_task = PythonOperator(
    task_id="get_last_run",
    python_callable=get_last_successful_run,
    dag=dag,
)

process_task = PythonOperator(
    task_id="process_data",
    python_callable=process_and_aggregate,
    dag=dag,
)

summary_task = PythonOperator(
    task_id="generate_summary",
    python_callable=generate_summary,
    dag=dag,
)

get_config_task >> [setup_table_task, get_last_run_task] >> process_task >> summary_task