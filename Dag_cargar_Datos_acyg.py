from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
import os
import re
import glob
import logging
import unicodedata
import pandas as pd
import io

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2023, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

dag = DAG(
    'dag_cargar_datos_acyg',
    default_args=default_args,
    description='DAG para procesar datos ACYG en el volumen DATA',
    schedule_interval=timedelta(days=1),
    catchup=False,
)

def process_data():
    data_path = '/opt/airflow/DATA'
    if not os.path.exists(data_path):
        logging.warning(f"Path {data_path} does not exist")
        return

    all_dfs = []

    for client in sorted(os.listdir(data_path)):
        client_path = os.path.join(data_path, client)
        if not os.path.isdir(client_path):
            continue
        found_any = False

        # Check for evaluacion folders directly under client
        for item in os.listdir(client_path):
            item_path = os.path.join(client_path, item)
            normalized_item = unicodedata.normalize('NFD', item.lower()).encode('ascii', 'ignore').decode('ascii')
            if os.path.isdir(item_path) and 'evaluacion' in normalized_item and 'inicial' in normalized_item:
                # Inside evaluacion, look for year folders
                has_year_folders = False
                for sub_item in os.listdir(item_path):
                    sub_path = os.path.join(item_path, sub_item)
                    if os.path.isdir(sub_path) and sub_item in ['2024', '2025']:
                        has_year_folders = True
                        for ext in ['*.xlsx', '*.xls']:
                            files = glob.glob(os.path.join(sub_path, ext))
                            for file_path in files:
                                try:
                                    df = pd.read_excel(file_path, sheet_name="LISTA CHEQUEO 50 T o RIESGO 4-5", header=7)
                                    all_dfs.append(df)
                                    found_any = True
                                except Exception as e:
                                    logging.error(f"Error loading {file_path}: {e}")
                # If no year folders, check for files directly in evaluacion
                if not has_year_folders:
                    for ext in ['*.xlsx', '*.xls']:
                        files = glob.glob(os.path.join(item_path, ext))
                        for file_path in files:
                            try:
                                df = pd.read_excel(file_path, sheet_name="LISTA CHEQUEO 50 T o RIESGO 4-5", header=7)
                                all_dfs.append(df)
                                found_any = True
                            except Exception as e:
                                logging.error(f"Error loading {file_path}: {e}")

        # Check for year folders under client, then evaluacion inside
        for year in ['2024', '2025']:
            year_path = os.path.join(client_path, year)
            if os.path.isdir(year_path):
                for item in os.listdir(year_path):
                    item_path = os.path.join(year_path, item)
                    normalized_item = unicodedata.normalize('NFD', item.lower()).encode('ascii', 'ignore').decode('ascii')
                    if os.path.isdir(item_path) and 'evaluacion' in normalized_item and 'inicial' in normalized_item:
                        for ext in ['*.xlsx', '*.xls']:
                            files = glob.glob(os.path.join(item_path, ext))
                            for file_path in files:
                                try:
                                    df = pd.read_excel(file_path, sheet_name="LISTA CHEQUEO 50 T o RIESGO 4-5", header=7)
                                    all_dfs.append(df)
                                    found_any = True
                                except Exception as e:
                                    logging.error(f"Error loading {file_path}: {e}")

        if not found_any:
            logging.info(f"Cliente: {client} - No se encontraron archivos en evaluacion inicial")

    if all_dfs:
        combined_df = pd.concat(all_dfs, ignore_index=True)
        buffer = io.StringIO()
        combined_df.info(buf=buffer)
        info_str = buffer.getvalue()
        logging.info(f"Combined DataFrame shape: {combined_df.shape}")
        logging.info(f"Combined DataFrame info:\n{info_str}")
        resultados_path = os.path.join(data_path, 'resultados')
        os.makedirs(resultados_path, exist_ok=True)
        output_file = os.path.join(resultados_path, 'combined_data.xlsx')
        combined_df.to_excel(output_file, index=False)
        logging.info(f"Combined DataFrame exported to {output_file}")
    else:
        logging.info("No dataframes were loaded from any files.")

process_data_task = PythonOperator(
    task_id='process_data',
    python_callable=process_data,
    dag=dag,
)