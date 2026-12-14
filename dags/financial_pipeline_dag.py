import csv
import os
from datetime import datetime, timedelta

import pymysql
from airflow.decorators import dag, task

from generator import COLUMNS, generate_rows, write_csv

DATA_DIR = '/opt/airflow/data'
ROWS_PER_BATCH = int(os.getenv('ROWS_PER_BATCH', '500'))

CREATE_TABLE_SQL = '''
CREATE TABLE IF NOT EXISTS transactions (
    transaction_id VARCHAR(36) PRIMARY KEY,
    account_id VARCHAR(20),
    customer_name VARCHAR(100),
    transaction_type VARCHAR(30),
    category VARCHAR(30),
    merchant VARCHAR(150),
    amount DECIMAL(14,2),
    currency CHAR(3),
    status VARCHAR(20),
    transaction_ts DATETIME,
    batch_id VARCHAR(40),
    loaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_batch (batch_id),
    INDEX idx_account (account_id)
)
'''

def get_connection():
    return pymysql.connect(
        host=os.getenv('MYSQL_HOST', 'mysql'),
        port=int(os.getenv('MYSQL_PORT', '3306')),
        user=os.getenv('MYSQL_USER'),
        password=os.getenv('MYSQL_PASSWORD'),
        database=os.getenv('MYSQL_DATABASE'),
        autocommit=False,
    )

@dag(
    dag_id='financial_data_pipeline',
    schedule='*/5 * * * *',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={'retries': 2, 'retry_delay': timedelta(seconds=30)},
)
def financial_data_pipeline():

    @task
    def generate_data(ts_nodash=None):
        batch_id = ts_nodash
        rows = generate_rows(ROWS_PER_BATCH, batch_id)
        path = os.path.join(DATA_DIR, 'transactions_' + batch_id + '.csv')
        write_csv(rows, path)
        return {'batch_id': batch_id, 'path': path}

    @task
    def load_to_mysql(info):
        with open(info['path'], newline='', encoding='utf-8') as f:
            rows = list(csv.DictReader(f))

        conn = get_connection()
        try:
            with conn.cursor() as cur:
                cur.execute(CREATE_TABLE_SQL)
                cur.execute(
                    'DELETE FROM transactions WHERE batch_id = %s',
                    (info['batch_id'],),
                )
                placeholders = ', '.join(['%s'] * len(COLUMNS))
                sql = (
                    'INSERT INTO transactions (' + ', '.join(COLUMNS) +
                    ') VALUES (' + placeholders + ')'
                )
                cur.executemany(
                    sql, [[r[c] for c in COLUMNS] for r in rows]
                )
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()
        return {'batch_id': info['batch_id'], 'rows_loaded': len(rows)}

    @task
    def verify_load(result):
        conn = get_connection()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    'SELECT COUNT(*) FROM transactions WHERE batch_id = %s',
                    (result['batch_id'],),
                )
                count = cur.fetchone()[0]
        finally:
            conn.close()
        if count != result['rows_loaded']:
            raise ValueError(
                'Expected ' + str(result['rows_loaded']) +
                ' rows but found ' + str(count)
            )
        return count

    info = generate_data()
    result = load_to_mysql(info)
    verify_load(result)

financial_data_pipeline()