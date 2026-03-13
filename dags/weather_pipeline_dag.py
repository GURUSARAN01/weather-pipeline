from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
import sys
import os

# INLINE your pipeline function (no external imports needed)
def run_weather_pipeline():
    """Your exact pipeline logic - inline version"""
    import requests
    import pandas as pd
    from sqlalchemy import create_engine
    
    # Your API key (replace with yours)
    API_KEY = "your_openweather_key_here"
    
    # Fetch Stuttgart weather
    url = f"http://api.openweathermap.org/data/2.5/weather?q=Stuttgart,DE&appid={API_KEY}&units=metric"
    response = requests.get(url).json()
    
    # Extract data
    data = {
        'timestamp': pd.Timestamp.now(),
        'temp': response['main']['temp'],
        'humidity': response['main']['humidity'],
        'description': response['weather'][0]['description']
    }
    
    # Save to CSV
    df = pd.DataFrame([data])
    df.to_csv('data/stuttgart_weather.csv', index=False)
    print(f"Weather saved: {data}")

default_args = {
    'owner': 'gurusaran',
    'depends_on_past': False,
    'start_date': datetime(2026, 3, 13),
    'email_on_failure': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

dag = DAG(
    'stuttgart_weather_pipeline',
    default_args=default_args,
    description='Daily Stuttgart weather pipeline',
    schedule_interval='@daily',
    catchup=False,
    tags=['de', 'weather'],
)

run_etl = PythonOperator(
    task_id='run_weather_pipeline',
    python_callable=run_weather_pipeline,
    dag=dag,
)
