from dotenv import load_dotenv
import os


import logging
from pathlib import Path
from datetime import datetime
import json
import pyarrow.parquet as parquet

import pandas as pd
import requests
from sqlalchemy import create_engine


# Define directories relative to this file
Base_Dir = Path(__file__).resolve().parent
Data_Dir = Base_Dir / "data"
Raw_Dir = Data_Dir / "raw"
Processed_Dir = Data_Dir / "processed"

# Ensure directories exist
Raw_Dir.mkdir(parents=True, exist_ok=True)
Processed_Dir.mkdir(parents=True, exist_ok=True)   

#logging configuration
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
)
logger =  logging.getLogger(__name__)

def extract_weather() -> Path:
    """Call Open-Meteo API to get weather data for Stuttgart and save raw JSON"""
    url = "https://api.open-meteo.com/v1/forecast"
    params = {
        "latitude" : 48.7823,
        "longitude": 9.177,
        "hourly": "temperature_2m,precipitation,relative_humidity_2m",
        "timezone": "Europe/Berlin"
    }

    logger.info("Requesting weather from Open-Meteo API")
    resp = requests.get(url, params=params, timeout=30)
    resp.raise_for_status()  # Raise an error for bad responses

    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    raw_path = Raw_Dir / f"Stuttagrt_weather_{ts}.json"
    raw_path.write_text(resp.text)
    logger.info(f"Saved raw json to {raw_path} ")

    return raw_path

def transform_weather(raw_path: Path) -> pd.DataFrame:
    """Transform raw JSON into a clean hourly table."""
    logger.info(f"Transforming raw data from {raw_path}")

    # Read bytes, decode with fallback, then parse JSON
    with open(raw_path, "rb") as f:
        raw_bytes = f.read()
    
    # Decode bytes to text with error handling
    raw_text = raw_bytes.decode("utf-8", errors="replace")
    data = json.loads(raw_text)

    hourly = data["hourly"]

    df = pd.DataFrame({
        "time": hourly["time"],
        "temperature_2m": hourly["temperature_2m"],
        "relativehumidity_2m": hourly["relative_humidity_2m"],
        "precipitation": hourly["precipitation"],
    })

    df["time"] = pd.to_datetime(df["time"])
    df["city"] = "Stuttgart"

    logger.info(f"Transformed {len(df)} rows")
    return df


    
def save_parquet(df: pd.DataFrame) -> Path:
        """Save the transformed DataFrame as a Parquet file"""
        ts = datetime.now().strftime("%Y%m%d_%H%M%S")
        parquet_path = Processed_Dir / f"Stuttgart_weather_{ts}.parquet"
        df.to_parquet(parquet_path, index=False)
        logger.info(f"Saved processed data to {parquet_path}")
        return parquet_path

def load_to_postgres(df: pd.DataFrame) -> None:
    """Load DataFrame into PostgreSQL table."""
    load_dotenv()
    
    db_user = os.getenv("DB_USER", "postgres")
    db_pass = os.getenv("DB_PASSWORD", "password")
    db_host = os.getenv("DB_HOST", "localhost")
    db_port = os.getenv("DB_PORT", "5432")
    db_name = os.getenv("DB_NAME", "weather_db")

    conn_str = f"postgresql://{db_user}:{db_pass}@{db_host}:{db_port}/{db_name}"
    engine = create_engine(conn_str)

    logger.info("Loading data into PostgreSQL table hourly_weather")
    df.to_sql(
        "hourly_weather",
        engine,
        if_exists="append",
        index=False,
    )
    logger.info("Load to PostgreSQL complete")

    
def run_pipeline():
        """Simple end-to-end pipeline: API → JSON → DataFrame → Parquet."""
        try:
            raw_path = extract_weather()
            df = transform_weather(raw_path)
            save_parquet(df)
            load_to_postgres(df)
            logger.info("ETL pipeline completed successfully")
        except Exception as e:
            logger.error(f"Error occurred while extracting weather data: {e}")
            raise