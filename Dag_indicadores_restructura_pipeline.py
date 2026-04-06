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
    'dag_indicadores_restructura_pipeline',
    default_args=default_args,
    description='DAG para procesar indicadores de restructura proceso y resultado en el volumen DATA',
    schedule_interval=timedelta(days=1),
    catchup=False,
)

def process_indicadores():
    data_path = '/opt/airflow/DATA'
    if not os.path.exists(data_path):
        logging.warning(f"Path {data_path} does not exist")
        return

    all_dfs = []
    years = [str(y) for y in range(2025, datetime.now().year + 2)]
    processed_files = set()

    for client in sorted(os.listdir(data_path)):
        client_path = os.path.join(data_path, client)
        if not os.path.isdir(client_path):
            continue
        found_years = {year: False for year in years}
        found_direct = False

        # Check for indicadores folders directly under client
        for item in os.listdir(client_path):
            item_path = os.path.join(client_path, item)
            normalized_item = unicodedata.normalize('NFD', item.lower()).encode('ascii', 'ignore').decode('ascii')
            if os.path.isdir(item_path) and 'indicadores' in normalized_item and 'estructura' in normalized_item and 'proceso' in normalized_item and 'resultado' in normalized_item:
                # Inside indicadores, look for year folders
                has_year_folders = False
                for sub_item in os.listdir(item_path):
                    sub_path = os.path.join(item_path, sub_item)
                    if os.path.isdir(sub_path) and sub_item in years:
                        has_year_folders = True
                        patterns = ['*.xlsx', '*.xls', '*.xlsm']
                        files = [os.path.join(sub_path, f) for f in os.listdir(sub_path) if any(fnmatch.fnmatch(f.lower(), p.lower()) for p in patterns)]
                        for file_path in files:
                            if file_path in processed_files:
                                continue
                            processed_files.add(file_path)
                            try:
                                df = pd.read_excel(file_path, sheet_name="INDICADORES DE RESTRUCTURA PROCESO Y RESULTADO (HOJA REGISTRO DE VARIABLES)", header=7)
                                all_dfs.append(df)
                                found_years[sub_item] = True
                                logging.info(f"Archivo encontrado para cliente {client}, año {sub_item}: {file_path}")
                                logging.info(f"DataFrame cargado: shape {df.shape}")
                            except Exception as e:
                                logging.error(f"Error loading {file_path}: {e}")
                # If no year folders, check for files directly in indicadores
                if not has_year_folders:
                    patterns = ['*.xlsx', '*.xls', '*.xlsm']
                    files = [os.path.join(item_path, f) for f in os.listdir(item_path) if any(fnmatch.fnmatch(f.lower(), p.lower()) for p in patterns)]
                    for file_path in files:
                        if file_path in processed_files:
                            continue
                        processed_files.add(file_path)
                        try:
                            df = pd.read_excel(file_path, sheet_name="INDICADORES DE RESTRUCTURA PROCESO Y RESULTADO (HOJA REGISTRO DE VARIABLES)", header=7)
                            all_dfs.append(df)
                            found_direct = True
                            logging.info(f"Archivo encontrado para cliente {client} (sin año especifico): {file_path}")
                            logging.info(f"DataFrame cargado: shape {df.shape}")
                        except Exception as e:
                            logging.error(f"Error loading {file_path}: {e}")

        # Check for year folders under client, then indicadores inside
        for year in years:
            year_path = os.path.join(client_path, year)
            if os.path.isdir(year_path):
                for item in os.listdir(year_path):
                    item_path = os.path.join(year_path, item)
                    normalized_item = unicodedata.normalize('NFD', item.lower()).encode('ascii', 'ignore').decode('ascii')
                    if os.path.isdir(item_path) and 'indicadores' in normalized_item and 'estructura' in normalized_item and 'proceso' in normalized_item and 'resultado' in normalized_item:
                        patterns = ['*.xlsx', '*.xls', '*.xlsm']
                        files = [os.path.join(item_path, f) for f in os.listdir(item_path) if any(fnmatch.fnmatch(f.lower(), p.lower()) for p in patterns)]
                        for file_path in files:
                            if file_path in processed_files:
                                continue
                            processed_files.add(file_path)
                            try:
                                df = pd.read_excel(file_path, sheet_name="INDICADORES DE RESTRUCTURA PROCESO Y RESULTADO (HOJA REGISTRO DE VARIABLES)", header=7)
                                all_dfs.append(df)
                                found_years[year] = True
                                logging.info(f"Archivo encontrado para cliente {client}, año {year}: {file_path}")
                                logging.info(f"DataFrame cargado: shape {df.shape}")
                            except Exception as e:
                                logging.error(f"Error loading {file_path}: {e}")

        # Log summary for client
        years_found = [year for year, found in found_years.items() if found]
        if years_found:
            logging.info(f"Cliente: {client} - Archivos encontrados para años: {', '.join(years_found)}")
        elif found_direct:
            logging.info(f"Cliente: {client} - Archivos encontrados sin carpeta de año")
        else:
            logging.warning(f"Cliente: {client} - No se encontraron archivos en indicadores restructura")
        missing_years = [year for year in years if not found_years[year]]
        if missing_years:
            logging.warning(f"Cliente: {client} - Años faltantes: {', '.join(missing_years)}")

    if all_dfs:
        combined_df = pd.concat(all_dfs, ignore_index=True)
        buffer = io.StringIO()
        combined_df.info(buf=buffer)
        info_str = buffer.getvalue()
        logging.info(f"Combined DataFrame shape: {combined_df.shape}")
        logging.info(f"Combined DataFrame info:\n{info_str}")
        resultados_path = os.path.join(data_path, 'resultados')
        os.makedirs(resultados_path, exist_ok=True)
        output_file = os.path.join(resultados_path, 'combined_indicadores.xlsx')
        combined_df.to_excel(output_file, index=False)
        logging.info(f"Combined DataFrame exported to {output_file}")
    else:
        logging.info("No dataframes were loaded from any files.")

process_indicadores_task = PythonOperator(
    task_id='process_indicadores',
    python_callable=process_indicadores,
    dag=dag,
)