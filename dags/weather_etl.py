import os
import pandas as pd
import requests
from datetime import datetime, timedelta
from sqlalchemy import create_engine
from airflow import DAG
from airflow.operators.python import PythonOperator

# --- Configuration Paths ---
BASE_PATH = "/opt/airflow/data"
RAW_CSV_PATH = f"{BASE_PATH}/raw_weather.csv"
CLEAN_STEP1_PATH = f"{BASE_PATH}/clean_step1.csv"
CLEAN_STEP2_PATH = f"{BASE_PATH}/clean_step2.csv"
INVALID_DIR = f"{BASE_PATH}/Invalid"
PROCESSED_PARQUET_PATH = f"{BASE_PATH}/processed_weather.parquet"

# 1. Extract
def extract_weather():
    url = "https://api.open-meteo.com/v1/forecast?latitude=13.75&longitude=100.51&hourly=temperature_2m,windspeed_10m&past_days=30"
    response = requests.get(url)
    return response.json()['hourly']

# 2. Transform (Data Quality Check)
def transform_task(ti):
    raw_data = ti.xcom_pull(task_ids='extract_task')
    df = pd.DataFrame(raw_data)
    df.columns = ['record_time', 'temp_celsius', 'wind_speed']
    
    # [Step A] เก็บข้อมูลดิบ "ทั้งหมด" ลง CSV ทันที
    df.to_csv(RAW_CSV_PATH, index=False)
    
    # [Step B] Data Quality Check
    # เงื่อนไข: ค่าว่าง OR อุณหภูมิเกิน 60
    invalid_mask = (df['temp_celsius'].isnull()) | (df['temp_celsius'] > 60)
    df_invalid = df[invalid_mask]
    df_valid = df[~invalid_mask]
    
    # เก็บข้อมูลเสียไปที่โฟลเดอร์ Invalid
    if not df_invalid.empty:
        os.makedirs(INVALID_DIR, exist_ok=True)
        df_invalid.to_csv(f"{INVALID_DIR}/invalid_records_{datetime.now().strftime('%Y%m%d')}.csv", index=False)
    
    # ส่งต่อข้อมูลที่ปกติ
    df_valid.to_csv(CLEAN_STEP1_PATH, index=False)

# 3. Process (Feature Engineering)
def process_task():
    df = pd.read_csv(CLEAN_STEP1_PATH)
    
    def categorize_temp(temp):
        if temp >= 35: return 'Very Hot'
        elif temp >= 30: return 'Hot'
        else: return 'Normal'
            
    df['temp_category'] = df['temp_celsius'].apply(categorize_temp)
    df.to_csv(CLEAN_STEP2_PATH, index=False)

# 4. Convert Format
def convert_task():
    df = pd.read_csv(CLEAN_STEP2_PATH)
    df.to_parquet(PROCESSED_PARQUET_PATH, engine='pyarrow', index=False)

# 5. Load
def load_task():
    df = pd.read_parquet(PROCESSED_PARQUET_PATH)
    # [Logic] กรองเฉพาะลมแรง > 10 เพื่อเข้า Database
    df_filtered = df[df['wind_speed'] > 10]
    
    engine = create_engine('postgresql+psycopg2://airflow:airflow@postgres:5432/weather_db')
    df_filtered.to_sql('daily_weather', engine, if_exists='replace', index=False)

# --- DAG Setup ---
with DAG(
    'final_weather_pipeline',
    default_args={'owner': 'airflow', 'retries': 1, 'retry_delay': timedelta(minutes=1)},
    schedule_interval='@daily',
    start_date=datetime(2023, 10, 1),
    catchup=False
) as dag:

    t1 = PythonOperator(task_id='extract_task', python_callable=extract_weather)
    t2 = PythonOperator(task_id='transform_task', python_callable=transform_task)
    t3 = PythonOperator(task_id='process_task', python_callable=process_task)
    t4 = PythonOperator(task_id='convert_task', python_callable=convert_task)
    t5 = PythonOperator(task_id='load_task', python_callable=load_task)

    t1 >> t2 >> t3 >> t4 >> t5