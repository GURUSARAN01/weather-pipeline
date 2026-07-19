# Stuttgart Weather Pipeline 🚀

**Production-ready daily ETL pipeline** using Apache Airflow. Fetches Stuttgart weather → processes → stores in Postgres.

[![Airflow](https://img.shields.io/badge/Airflow-2.9-orange.svg)](https://airflow.apache.org/)
[![Docker](https://img.shields.io/badge/Docker-Compose-blue.svg)](https://www.docker.com/)
[![Python](https://img.shields.io/badge/Python-3.12-green.svg)](https://python.org/)
[![Postgres](https://img.shields.io/badge/PostgreSQL-16-blue.svg)](https://postgresql.org/)

## 🎯 Features
- **Daily scheduled** Airflow DAG (`@daily`)
- Live **web monitoring** (localhost:8080)
- **Dockerized** (Postgres + Airflow)
- **Error retries** (production-grade)
- **Data persistence** (CSV + Postgres ready)

## 🏃‍♂️ Quick Start (3 min)
```bash
git clone https://github.com/YOUR_USERNAME/weather-pipeline.git
cd weather-pipeline
docker-compose up
# http://localhost:8080 (admin/admin)
# Toggle "stuttgart_weather_pipeline" ON → Trigger!
