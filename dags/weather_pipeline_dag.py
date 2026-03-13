from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

def run_weather_pipeline():
    import requests
    import pandas as pd
    
    # OPEN-METEO (FREE, no key needed)
    url = "https://api.open-meteo.com/v1/forecast?latitude=48.7758&longitude=9.1829&current_weather=true&hourly=relative_humidity_2m&timezone=Europe%2FBerlin"
    
    response = requests.get(url).json()
    
    # Error check
    if 'error' in response:
        raise ValueError(f"API Error: {response['reason']}")
    
    current = response['current_weather']
    data = {
        'timestamp': pd.Timestamp.now(),
        'temp': current['temperature'],
        'humidity': response['hourly']['relative_humidity_2m'][0],
        'description': 'clear'  # Simplified
    }
    
    # AIRFLOW DOCKER PATH
    df = pd.DataFrame([data])
    df.to_csv('/opt/airflow/stuttgart_weather.csv', index=False)
    print(f"SUCCESS: {data}")

default_args = {
    'owner': 'gurusaran',
    'start_date': datetime(2026, 3, 13),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

dag = DAG(
    'stuttgart_weather_pipeline',
    default_args=default_args,
    schedule_interval='@daily',
    catchup=False,
    tags=['de', 'weather', 'airflow'],
)

PythonOperator(
    task_id='run_weather_pipeline',
    python_callable=run_weather_pipeline,
    dag=dag,
)
