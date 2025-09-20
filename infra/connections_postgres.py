# infra/connections_postgres.py
import psycopg2
import psycopg2.extras
import pandas as pd
import atexit
from abc import ABC
from typing import List, Dict, Any, Optional
import logging


class PostgresConnector(ABC):
    """PostgreSQL connector base class"""

    def __init__(self, host: str, port: int, database: str, user: str, password: str) -> None:
        self.connection_params = {
            "host": host,
            "port": port,
            "database": database,
            "user": user,
            "password": password
        }
        self.connection = None
        self._connect()
        atexit.register(self.close)

    def _connect(self) -> None:
        """Establish database connection"""
        try:
            self.connection = psycopg2.connect(**self.connection_params)
            self.connection.autocommit = False
            logging.info(f"Connected to PostgreSQL database: {self.connection_params['database']}")
        except Exception as e:
            logging.error(f"Failed to connect to PostgreSQL: {e}")
            raise

    def _ensure_connection(self) -> None:
        """Ensure connection is active, reconnect if needed"""
        if self.connection is None or self.connection.closed:
            self._connect()

    def execute_sql(self, sql: str, params: tuple = None) -> None:
        """Execute SQL statement"""
        self._ensure_connection()
        try:
            with self.connection.cursor() as cursor:
                cursor.execute(sql, params)
                self.connection.commit()
                logging.debug(f"Executed SQL: {sql[:100]}...")
        except Exception as e:
            self.connection.rollback()
            logging.error(f"SQL execution failed: {e}")
            raise

    def execute_sql_file(self, sql_file_path: str) -> None:
        """Execute SQL file"""
        with open(sql_file_path, 'r') as file:
            sql_content = file.read().strip()
        
        if not sql_content:
            logging.warning(f"SQL file is empty: {sql_file_path}")
            return
        
        self._ensure_connection()
        try:
            with self.connection.cursor() as cursor:
                cursor.execute(sql_content)
                self.connection.commit()
                logging.info(f"Executed SQL file: {sql_file_path}")
        except Exception as e:
            self.connection.rollback()
            logging.error(f"SQL file execution failed: {e}")
            raise

    def fetch_all(self, sql: str, params: tuple = None) -> List[Dict]:
        """Fetch all results as list of dictionaries"""
        self._ensure_connection()
        try:
            with self.connection.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cursor:
                cursor.execute(sql, params)
                return [dict(row) for row in cursor.fetchall()]
        except Exception as e:
            logging.error(f"Query execution failed: {e}")
            raise

    def fetch_one(self, sql: str, params: tuple = None) -> Optional[Dict]:
        """Fetch single result as dictionary"""
        self._ensure_connection()
        try:
            with self.connection.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cursor:
                cursor.execute(sql, params)
                result = cursor.fetchone()
                return dict(result) if result else None
        except Exception as e:
            logging.error(f"Query execution failed: {e}")
            raise

    def table_exists(self, table_name: str, schema: str = 'public') -> bool:
        """Check if table exists"""
        sql = """
        SELECT EXISTS (
            SELECT FROM information_schema.tables 
            WHERE table_schema = %s AND table_name = %s
        );
        """
        result = self.fetch_one(sql, (schema, table_name))
        return result['exists'] if result else False

    def get_table_row_count(self, table_name: str, schema: str = 'public') -> int:
        """Get row count for a table"""
        full_table_name = f"{schema}.{table_name}" if schema != 'public' else table_name
        sql = f"SELECT COUNT(*) as count FROM {full_table_name}"
        result = self.fetch_one(sql)
        return result['count'] if result else 0

    def close(self) -> None:
        """Close database connection"""
        if self.connection and not self.connection.closed:
            self.connection.close()
            logging.info("PostgreSQL connection closed")


class PostgresDataLoader(PostgresConnector):
    """PostgreSQL data loader with bulk operations"""
    
    def bulk_insert_dataframe(self, df: pd.DataFrame, table_name: str, schema: str = 'public', 
                        if_exists: str = 'append', chunksize: int = 1000) -> int:
        """Bulk insert pandas DataFrame"""
        if df.empty:
            return 0
            
        self._ensure_connection()
        full_table_name = f"{schema}.{table_name}" if schema != 'public' else table_name
        
        try:
            columns = df.columns.tolist()
            placeholders = ', '.join(['%s'] * len(columns))
            column_names = ', '.join(columns)
            
            insert_sql = f"""
            INSERT INTO {full_table_name} ({column_names}) 
            VALUES ({placeholders})
            """
            
            data_tuples = [tuple(row) for row in df.values]
            
            with self.connection.cursor() as cursor:
                psycopg2.extras.execute_batch(
                    cursor, 
                    insert_sql, 
                    data_tuples, 
                    page_size=chunksize
                )
            
            self.connection.commit()
            logging.info(f"Inserted {len(df)} rows into {full_table_name}")
            return len(df)
            
        except Exception as e:
            self.connection.rollback()
            logging.error(f"Bulk insert failed for {full_table_name}: {e}")
            raise
    
    def bulk_upsert(self, df: pd.DataFrame, table_name: str, 
                primary_key_cols: List[str], schema: str = 'public', 
                update_condition: str = None) -> int:
        """Bulk upsert with optional conditional update"""
        if df.empty:
            return 0

        self._ensure_connection()
        full_table_name = f"{schema}.{table_name}" if schema != 'public' else table_name
        
        try:
            columns = df.columns.tolist()
            placeholders = ', '.join(['%s'] * len(columns))
            column_names = ', '.join(columns)
            
            pk_conflict = ', '.join(primary_key_cols)
            update_cols = [col for col in columns if col not in primary_key_cols]
            update_clause = ', '.join([f"{col} = EXCLUDED.{col}" for col in update_cols])
            
            where_clause = ""
            if update_condition:
                where_clause = f"WHERE {update_condition}"
            
            upsert_sql = f"""
            INSERT INTO {full_table_name} ({column_names}) 
            VALUES ({placeholders})
            ON CONFLICT ({pk_conflict}) 
            DO UPDATE SET {update_clause}
            {where_clause}
            """
            
            data_tuples = [tuple(row) for row in df.values]
            
            with self.connection.cursor() as cursor:
                psycopg2.extras.execute_batch(
                    cursor, 
                    upsert_sql, 
                    data_tuples, 
                    page_size=1000
                )
            
            self.connection.commit()
            logging.info(f"Upserted {len(df)} rows into {full_table_name}")
            return len(df)
            
        except Exception as e:
            self.connection.rollback()
            logging.error(f"Bulk upsert failed for {full_table_name}: {e}")
            raise
        
    def create_schema_if_not_exists(self, schema: str) -> None:
        """Create schema if it doesn't exist"""
        sql = f"CREATE SCHEMA IF NOT EXISTS {schema}"
        self.execute_sql(sql)
        logging.info(f"Schema created or exists: {schema}")

    def truncate_table(self, table_name: str, schema: str = 'public') -> None:
        """Truncate table"""
        full_table_name = f"{schema}.{table_name}" if schema != 'public' else table_name
        sql = f"TRUNCATE TABLE {full_table_name}"
        self.execute_sql(sql)
        logging.info(f"Truncated table: {full_table_name}")

    def get_batch_summary(self, table_name: str, batch_id: str, schema: str = 'public') -> Dict:
        """Get summary statistics for a specific batch"""
        full_table_name = f"{schema}.{table_name}" if schema != 'public' else table_name
        
        sql = f"""
        SELECT 
            COUNT(*) as row_count,
            MIN(created_at) as first_inserted,
            MAX(created_at) as last_inserted
        FROM {full_table_name}
        WHERE batch_id = %s
        """
        
        result = self.fetch_one(sql, (batch_id,))
        return result if result else {}