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
import fnmatch
import difflib

def is_plan_folder(name):
    normalized = unicodedata.normalize('NFD', name.lower()).encode('ascii', 'ignore').decode('ascii')
    return 'plan' in normalized and 'trabajo' in normalized

def is_relevant_file(filename):
    normalized = unicodedata.normalize('NFD', filename.lower()).encode('ascii', 'ignore').decode('ascii')
    return any(keyword in normalized for keyword in ['plan', 'trabajo', 'anual'])

def read_plan_df(file_path):
    try:
        with pd.ExcelFile(file_path) as xls:
            sheet_names = xls.sheet_names
            matches = difflib.get_close_matches('Resumen', sheet_names, n=1, cutoff=0.5)
            if matches:
                df = pd.read_excel(xls, sheet_name=matches[0], header=7)
                return df
            else:
                logging.warning(f"No suitable sheet found in {file_path}")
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
    'dag_plan_anual_trabajo_pipeline',
    default_args=default_args,
    description='DAG para procesar plan anual de trabajo en el volumen DATA',
    schedule_interval=timedelta(days=1),
    catchup=False,
)

def process_plan_anual():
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

        # Check for plan anual folders directly under client
        for item in os.listdir(client_path):
            item_path = os.path.join(client_path, item)
            if os.path.isdir(item_path) and is_plan_folder(item):
                # Inside plan anual, look for year folders
                has_year_folders = False
                for sub_item in os.listdir(item_path):
                    sub_path = os.path.join(item_path, sub_item)
                    if os.path.isdir(sub_path) and re.match(r'^\d{4}$', sub_item) and int(sub_item) >= 2024:
                        has_year_folders = True
                        patterns = ['*.xlsx', '*.xls', '*.xlsm']
                        files = [os.path.join(sub_path, f) for f in os.listdir(sub_path) if any(fnmatch.fnmatch(f.lower(), p.lower()) for p in patterns) and is_relevant_file(f)]
                        for file_path in files:
                            df = read_plan_df(file_path)
                            if df is not None:
                                all_dfs.append(df)
                                found_years.add(sub_item)
                                logging.info(f"Archivo encontrado para cliente {client}, año {sub_item}: {file_path}")
                                logging.info(f"DataFrame cargado: shape {df.shape}")
                # If no year folders, check for files directly in plan anual
                if not has_year_folders:
                    patterns = ['*.xlsx', '*.xls', '*.xlsm']
                    files = [os.path.join(item_path, f) for f in os.listdir(item_path) if any(fnmatch.fnmatch(f.lower(), p.lower()) for p in patterns) and is_relevant_file(f)]
                    for file_path in files:
                        df = read_plan_df(file_path)
                        if df is not None:
                            all_dfs.append(df)
                            found_direct = True
                            logging.info(f"Archivo encontrado para cliente {client} (sin año especifico): {file_path}")
                            logging.info(f"DataFrame cargado: shape {df.shape}")

        # Check for year folders under client, then plan anual inside
        for item in os.listdir(client_path):
            if os.path.isdir(os.path.join(client_path, item)) and re.match(r'^\d{4}$', item) and int(item) >= 2024:
                year = item
                year_path = os.path.join(client_path, year)
                for sub_item in os.listdir(year_path):
                    sub_path = os.path.join(year_path, sub_item)
                    if os.path.isdir(sub_path) and is_plan_folder(sub_item):
                        patterns = ['*.xlsx', '*.xls', '*.xlsm']
                        files = [os.path.join(sub_path, f) for f in os.listdir(sub_path) if any(fnmatch.fnmatch(f.lower(), p.lower()) for p in patterns) and is_relevant_file(f)]
                        for file_path in files:
                            df = read_plan_df(file_path)
                            if df is not None:
                                all_dfs.append(df)
                                found_years.add(year)
                                logging.info(f"Archivo encontrado para cliente {client}, año {year}: {file_path}")
                                logging.info(f"DataFrame cargado: shape {df.shape}")

        # Log summary for client
        years_found = sorted(list(found_years))
        if years_found:
            logging.info(f"Cliente: {client} - Archivos encontrados para años: {', '.join(years_found)}")
        elif found_direct:
            logging.info(f"Cliente: {client} - Archivos encontrados sin carpeta de año")
        else:
            logging.info(f"Cliente: {client} - No se encontraron archivos en plan anual de trabajo")

    if all_dfs:
        combined_df = pd.concat(all_dfs, ignore_index=True)
        buffer = io.StringIO()
        combined_df.info(buf=buffer)
        info_str = buffer.getvalue()
        logging.info(f"Combined DataFrame shape: {combined_df.shape}")
        logging.info(f"Combined DataFrame info:\n{info_str}")
        resultados_path = os.path.join(data_path, 'resultados')
        os.makedirs(resultados_path, exist_ok=True)
        output_file = os.path.join(resultados_path, 'combined_plan_anual.xlsx')
        combined_df.to_excel(output_file, index=False)
        logging.info(f"Combined DataFrame exported to {output_file}")
    else:
        logging.info("No dataframes were loaded from any files.")

process_plan_anual_task = PythonOperator(
    task_id='process_plan_anual',
    python_callable=process_plan_anual,
    dag=dag,
)