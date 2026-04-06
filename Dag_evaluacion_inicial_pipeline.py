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
import difflib

def is_evaluacion_folder(name):
    normalized = unicodedata.normalize('NFD', name.lower()).encode('ascii', 'ignore').decode('ascii')
    return 'evalu' in normalized and any(keyword in normalized for keyword in ['inic', 'prior', 'identif'])

def is_relevant_file(filename):
    normalized = unicodedata.normalize('NFD', filename.lower()).encode('ascii', 'ignore').decode('ascii')
    return any(keyword in normalized for keyword in ['evalu', 'prior', 'identif'])

def read_evaluation_df(file_path):
    try:
        excel_file = pd.ExcelFile(file_path)
        sheet_names = excel_file.sheet_names
        matches = difflib.get_close_matches('Lista de Chequeo', sheet_names, n=1, cutoff=0.5)
        if matches:
            df = pd.read_excel(file_path, sheet_name=matches[0], header=7)
            return df
        else:
            logging.error(f"No suitable sheet found in {file_path}")
            return None
    except Exception as e:
        logging.error(f"Error loading {file_path}: {e}")
        return None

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
    'dag_evaluacion_inicial_pipeline',
    default_args=default_args,
    description='DAG para procesar evaluación inicial de prioridades en el volumen DATA',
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
        found_years = set()
        found_direct = False

        # Check for evaluacion folders directly under client
        for item in os.listdir(client_path):
            item_path = os.path.join(client_path, item)
            if os.path.isdir(item_path) and is_evaluacion_folder(item):
                # Inside evaluacion, look for year folders
                has_year_folders = False
                for sub_item in os.listdir(item_path):
                    sub_path = os.path.join(item_path, sub_item)
                    if os.path.isdir(sub_path) and re.match(r'^\d{4}$', sub_item) and int(sub_item) >= 2024:
                        has_year_folders = True
                        for ext in ['*.xlsx', '*.xls']:
                            files = glob.glob(os.path.join(sub_path, ext))
                            for file_path in files:
                                if is_relevant_file(os.path.basename(file_path)):
                                    df = read_evaluation_df(file_path)
                                    if df is not None:
                                        all_dfs.append(df)
                                        found_years.add(sub_item)
                                        logging.info(f"Archivo encontrado para cliente {client}, año {sub_item}: {file_path}")
                # If no year folders, check for files directly in evaluacion
                if not has_year_folders:
                    for ext in ['*.xlsx', '*.xls']:
                        files = glob.glob(os.path.join(item_path, ext))
                        for file_path in files:
                            if is_relevant_file(os.path.basename(file_path)):
                                df = read_evaluation_df(file_path)
                                if df is not None:
                                    all_dfs.append(df)
                                    found_direct = True
                                    logging.info(f"Archivo encontrado para cliente {client} (sin año especifico): {file_path}")

        # Check for year folders under client, then evaluacion inside
        for item in os.listdir(client_path):
            if os.path.isdir(os.path.join(client_path, item)) and re.match(r'^\d{4}$', item) and int(item) >= 2024:
                year = item
                year_path = os.path.join(client_path, year)
                for sub_item in os.listdir(year_path):
                    sub_path = os.path.join(year_path, sub_item)
                    if os.path.isdir(sub_path) and is_evaluacion_folder(sub_item):
                        for ext in ['*.xlsx', '*.xls']:
                            files = glob.glob(os.path.join(sub_path, ext))
                            for file_path in files:
                                if is_relevant_file(os.path.basename(file_path)):
                                    df = read_evaluation_df(file_path)
                                    if df is not None:
                                        all_dfs.append(df)
                                        found_years.add(year)
                                        logging.info(f"Archivo encontrado para cliente {client}, año {year}: {file_path}")

        # Log summary for client
        years_found = sorted(list(found_years))
        if years_found:
            logging.info(f"Cliente: {client} - Archivos encontrados para años: {', '.join(years_found)}")
        elif found_direct:
            logging.info(f"Cliente: {client} - Archivos encontrados sin carpeta de año")
        else:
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