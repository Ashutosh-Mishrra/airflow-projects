from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import requests
import pandas as pd
import os


# --- ETL Functions ---
def extract(**context):
    url = "https://api.binance.com/api/v3/ticker/price?symbol=BTCUSDT"
    response = requests.get(url)
    data = response.json()
    context['ti'].xcom_push(key='crypto_data', value=data)


def transform(**context):
    data = context['ti'].xcom_pull(key='crypto_data', task_ids='extract')
    transformed = {
        'timestamp': datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S'),
        'BTC_USD': float(data['price'])
    }
    context['ti'].xcom_push(key='transformed_data', value=transformed)


def load(**context):
    data = context['ti'].xcom_pull(key='transformed_data', task_ids='transform')
    output_path = '/opt/airflow/data/crypto_prices.csv'

    # If CSV exists, append; else create
    df = pd.DataFrame([data])
    if os.path.exists(output_path):
        df.to_csv(output_path, mode='a', header=False, index=False)
    else:
        df.to_csv(output_path, index=False)


# --- DAG Definition ---
with DAG(
    dag_id='crypto_price_etl',
    start_date=datetime(2025, 1, 1),
    schedule="*/20 * * * *",  # Run at minutes 0, 20, and 40 of every hour
    catchup=False,
    tags=['ETL', 'crypto'],
) as dag:

    t1 = PythonOperator(task_id='extract', python_callable=extract)
    t2 = PythonOperator(task_id='transform', python_callable=transform)
    t3 = PythonOperator(task_id='load', python_callable=load)

    t1 >> t2 >> t3
