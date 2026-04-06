from datetime import datetime, timedelta
import logging
import re
import unicodedata
import pandas as pd
import io
import difflib
import tempfile
import os
import shutil
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.google.common.hooks.base_google import GoogleBaseHook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from googleapiclient.discovery import build
from googleapiclient.http import MediaIoBaseDownload

# ============================================================================
# HELPER FUNCTIONS
# ============================================================================

def normalize_text(text):
    return unicodedata.normalize('NFD', text.lower()).encode('ascii', 'ignore').decode('ascii')

def is_evaluacion_folder(name):
    normalized = normalize_text(name)
    return 'evalu' in normalized and any(keyword in normalized for keyword in ['inic', 'prior', 'identif'])

def is_relevant_file(filename):
    normalized = normalize_text(filename)
    return any(keyword in normalized for keyword in ['evalu', 'prior', 'identif'])

def is_relevant_folder_for_exploration(folder_name, current_depth):
    norm_name = normalize_text(folder_name)
    if current_depth == 0: return 'sistemas' in norm_name and 'gestion' in norm_name and 'clientes' in norm_name
    if current_depth == 1: return norm_name == 'activos'
    if current_depth == 2:
        skip_words = ['sgsst', 'sg-sst', 'otras', 'temporal', 'borradores']
        return not any(word in norm_name for word in skip_words)
    if current_depth == 3 or current_depth == 4:
        is_year = bool(re.match(r'^\d{4}$', folder_name))
        is_evaluacion = is_evaluacion_folder(folder_name)
        return is_year or is_evaluacion
    return False

def read_evaluation_df(file_path):
    try:
        excel_file = pd.ExcelFile(file_path)
        sheet_names = excel_file.sheet_names
        matches = difflib.get_close_matches('Lista de Chequeo', sheet_names, n=1, cutoff=0.5)
        
        if matches:
            # Leer el excel asumiendo headers en filas 7 y 8 (índices 6 y 7 en Pandas)
            df = pd.read_excel(file_path, sheet_name=matches[0], header=[6, 7])
            
            new_columns = []
            col_counts = {}
            last_top_level = ""
            
            for col in df.columns:
                top_level = str(col[0]).strip() if pd.notna(col[0]) else ""
                bottom_level = str(col[1]).strip() if pd.notna(col[1]) else ""
                
                # Arrastrar el header superior si es una celda combinada o vacía
                if "Unnamed" not in top_level and top_level:
                    last_top_level = top_level
                else:
                    top_level = last_top_level
                    
                col_str = top_level
                if "Unnamed" not in bottom_level and bottom_level:
                    col_str += " " + bottom_level
                    
                norm_str = normalize_text(col_str)
                
                # Identificación robusta de columnas a partir de palabras clave
                std_name = "otra"
                if "numeral" in norm_str: std_name = "numeral"
                elif "marco legal" in norm_str: std_name = "marco_legal"
                elif "criterio" in norm_str: std_name = "criterio"
                elif "modo" in norm_str and "verific" in norm_str: std_name = "modo_verificacion"
                elif "cumple" in norm_str: std_name = "cumple"
                elif "no justifica" in norm_str: std_name = "no_aplica_no_justifica"
                elif "justifica" in norm_str: std_name = "no_aplica_justifica"
                elif "calificacion" in norm_str: std_name = "calificacion"
                elif "observacion" in norm_str: std_name = "observaciones"
                else:
                    # Limpiar columna no identificada
                    std_name = re.sub(r'[^a-z0-9]', '_', norm_str)
                    std_name = re.sub(r'_+', '_', std_name).strip('_')
                
                if not std_name:
                    std_name = "columna_vacia"
                
                # Si una columna se repite, le añadimos un sufijo (_2, _3, etc.)
                if std_name in col_counts:
                    col_counts[std_name] += 1
                    final_name = f"{std_name}_{col_counts[std_name]}"
                else:
                    col_counts[std_name] = 1
                    final_name = std_name
                    
                new_columns.append(final_name)
                
            df.columns = new_columns
            
            # Limpiar filas basurilla debajo del header
            df.dropna(how='all', inplace=True)
            
            logging.info(f"    ✓ Hoja '{matches[0]}' leída robustamente con header=[6, 7] -> {len(new_columns)} cols.")
            return df, None
        else:
            msg = f"No se encontró hoja adecuada. Disponibles: {', '.join(sheet_names)}"
            logging.error(f"    ✗ {msg}")
            return None, msg
    except Exception as e:
        msg = f"Error cargando archivo Excel: {str(e)}"
        logging.error(f"    ✗ {msg}")
        return None, msg

def download_file_from_drive(service, file_id, destination_path):
    try:
        logging.info(f"    [HTTP] Iniciando peticion get_media para file_id={file_id}")
        request = service.files().get_media(fileId=file_id)
        logging.info(f"    [IO] Abriendo path local para escritura: {destination_path}")
        with open(destination_path, 'wb') as fh:
            downloader = MediaIoBaseDownload(fh, request)
            done = False
            while not done:
                status, done = downloader.next_chunk()
                if status:
                    logging.info(f"    [PROGRESO] Descargado {int(status.progress() * 100)}%")
        logging.info(f"    [ÉXITO] Descarga completada: {destination_path}")
        return True
    except Exception as e:
        logging.error(f"    [ERROR CRITICO] Error descargando id {file_id} hacia {destination_path}: {e}")
        return False

# ============================================================================
# TAREAS DEL DAG
# ============================================================================

def get_drive_service():
    logging.info("[INFO] Intentando conectar con Google Drive (googleautomatizaciones)...")
    gcp_hook = GoogleBaseHook(gcp_conn_id='googleautomatizaciones')
    creds = gcp_hook.get_credentials()
    if hasattr(creds, 'with_scopes'):
        creds = creds.with_scopes(['https://www.googleapis.com/auth/drive'])
    return build('drive', 'v3', credentials=creds)

def t1_discover_evaluacion_files_task(**kwargs):
    logging.info(">>> TAREA 1: DESCUBRIMIENTO DE ARCHIVOS EN GOOGLE DRIVE")
    try:
        service = get_drive_service()
        logging.info("✅ [ÉXITO] Conexión a Google Drive establecida.")
    except Exception as e:
        logging.error(f"❌ [CRÍTICO] Falló conexión: {e}")
        raise e

    def get_full_path(file_id, current_path=None):
        if current_path is None: current_path = []
        try:
            file_obj = service.files().get(fileId=file_id, fields='id, name, parents').execute()
            current_path.append(file_obj.get('name', 'Unknown'))
            parents = file_obj.get('parents', [])
            if not parents: return "/" + "/".join(reversed(current_path))
            return get_full_path(parents[0], current_path)
        except Exception:
            return "/" + "/".join(reversed(current_path))

    def list_files_recursively(folder_id=None, all_items=None, current_depth=0, path_context=""):
        if all_items is None: all_items = []
        if current_depth > 5: return all_items
        
        query = f"'{folder_id}' in parents and trashed = false" if folder_id else "trashed = false"
        page_token = None
        while True:
            try:
                response = service.files().list(
                    q=query, fields="nextPageToken, files(id, name, mimeType, parents)",
                    pageSize=1000, pageToken=page_token
                ).execute()
                
                files = response.get('files', [])
                for f in files: f['__path_context'] = path_context
                all_items.extend(files)
                
                for file in files:
                    if file.get('mimeType') == 'application/vnd.google-apps.folder':
                        folder_name = file.get('name', '')
                        if is_relevant_folder_for_exploration(folder_name, current_depth):
                            new_path = f"{path_context}/{folder_name}" if path_context else folder_name
                            list_files_recursively(file['id'], all_items, current_depth + 1, new_path)
                
                page_token = response.get('nextPageToken')
                if not page_token: break
            except Exception as e:
                logging.error(f"[ERROR] Listando archivos: {e}")
                break
        return all_items

    logging.info("[INFO] Explorando estructura de carpetas (recursivo)...")
    items = list_files_recursively()
    
    files_to_process = []
    
    for item in items:
        mime_type = item.get('mimeType', '')
        if 'folder' in mime_type: continue
        name = item.get('name', '')
        if not name.endswith(('.xlsx', '.xls', '.xlsm')): continue
        if not is_relevant_file(name): continue
        
        full_path = f"{item['__path_context']}/{item['name']}" if '__path_context' in item else get_full_path(item['id'], [])
        
        if not is_evaluacion_folder(full_path.split('/')[-2] if len(full_path.split('/')) > 1 else ''):
            path_parts = full_path.split('/')
            has_evaluacion = any(is_evaluacion_folder(part) for part in path_parts)
            if not has_evaluacion: continue
        
        parts = [p for p in full_path.split('/') if p]
        client_name = None
        year_found = None
        
        try:
            activos_idx = next(i for i, p in enumerate(parts) if normalize_text(p) == 'activos')
            if activos_idx + 1 < len(parts): client_name = parts[activos_idx + 1]
        except StopIteration:
            continue
            
        for part in parts:
            if re.match(r'^\d{4}$', part) and int(part) >= 2024:
                year_found = part
                break
                
        if not client_name: continue
        
        files_to_process.append({
            'id': item['id'],
            'name': name,
            'client': client_name,
            'year': year_found or 'Unknown',
            'path': full_path
        })
        
    logging.info("=================================================================================")
    for idx, f in enumerate(files_to_process, 1):
        logging.info(f"  {idx}. Cliente: [{f['client']}] | Año: [{f['year']}] | Archivo: {f['name']}")
    logging.info(f"Total archivos listados: {len(files_to_process)}")
    logging.info("=================================================================================")
    
    return files_to_process

def t2_download_files_task(**kwargs):
    ti = kwargs['ti']
    files_to_process = ti.xcom_pull(task_ids='discover_evaluacion_files_task')
    
    if not files_to_process:
        logging.warning("No hay archivos para descargar. Fin de tarea.")
        return None
        
    logging.info(f">>> TAREA 2: DESCARGA DE ARCHIVOS ({len(files_to_process)} archivos)")
    
    try:
        service = get_drive_service()
        logging.info("✅ [ÉXITO] Conexión a Drive para descargas lista.")
    except Exception as e:
        logging.error(f"❌ [CRÍTICO] Error de conexión: {e}")
        raise e
        
    base_path = os.path.dirname(os.path.abspath(__file__))
    raw_dir = os.path.join(os.path.dirname(base_path), 'DATA', 'evaluacion_inicial')
    
    logging.info(f"    [INIT] raw_dir establecido para descargas en: {raw_dir}")
    try:
        logging.info(f"    [ACCION] Intentando crear directorio {raw_dir} (si no existe)...")
        os.makedirs(raw_dir, exist_ok=True)
        logging.info(f"    [OK] Directorio creado o ya existente: {raw_dir}")
    except Exception as e:
        logging.error(f"    [ERROR] No se pudo crear el directorio {raw_dir}: {e}")
        raise
    
    downloaded_files = []
    
    for f in files_to_process:
        client_name, year_found, name, file_id = f['client'], f['year'], f['name'], f['id']
        local_path = os.path.join(raw_dir, f"{client_name}_{year_found}_{name}")
        
        logging.info(f"📥 Descargando: {name}...")
        if download_file_from_drive(service, file_id, local_path):
            f_copy = f.copy()
            f_copy['local_raw_path'] = local_path
            downloaded_files.append(f_copy)
            logging.info("   ✓ Éxito.")
        else:
            logging.error("   ✗ Fallo en descarga.")
            
    logging.info(f"Descargas completadas: {len(downloaded_files)}/{len(files_to_process)}")
    
    return {
        'raw_dir': raw_dir,
        'files': downloaded_files
    }

def t3_parse_and_save_dataframes_task(**kwargs):
    ti = kwargs['ti']
    download_info = ti.xcom_pull(task_ids='download_files_task')
    
    if not download_info or not download_info.get('files'):
        logging.warning("No hay archivos descargados parar parsear. Fin.")
        return None
        
    raw_dir = download_info['raw_dir']
    downloaded_files = download_info['files']
    
    logging.info(f">>> TAREA 3: EXTRACCIÓN Y PARSEO DE DATAFRAMES ({len(downloaded_files)} archivos)")
    
    try:
        logging.info("    [ACCION] Creando directorio temporal para archivos procesados (Pickle)...")
        processed_dir = tempfile.mkdtemp(prefix='evaluacion_processed_')
        logging.info(f"    [OK] Directorio processed creado exitosamente en: {processed_dir}")
    except Exception as e:
        logging.error(f"    [ERROR] No se pudo crear el directorio temporal: {e}")
        raise
        
    processed_files = []
    
    for f in downloaded_files:
        local_path = f['local_raw_path']
        client_name, year_found, name = f['client'], f['year'], f['name']
        
        logging.info(f"🔍 Evaluando: {name}")
        df, error_reason = read_evaluation_df(local_path)
        
        if df is not None:
            df['cliente'] = client_name
            df['año'] = year_found
            df['archivo_origen'] = name
            
            # Guardamos intermedio como pickle para mantener la integridad de Pandas
            intermediate_path = os.path.join(processed_dir, f"{client_name}_{year_found}_{name}.pkl")
            try:
                df.to_pickle(intermediate_path)
                f_copy = f.copy()
                f_copy['processed_pkl_path'] = intermediate_path
                processed_files.append(f_copy)
                logging.info(f"   ✓ Extraído correctamente -> shape: {df.shape}")
            except Exception as e:
                logging.error(f"   ✗ Error guardando Pickle: {e}")
        else:
            logging.error(f"   ✗ Error parseando Excel: {error_reason}")
            
    logging.info(f"Archivos parseados exitosamente: {len(processed_files)}/{len(downloaded_files)}")
    
    return {
        'raw_dir': raw_dir,
        'processed_dir': processed_dir,
        'files': processed_files
    }

def t4_combine_and_export_task(**kwargs):
    ti = kwargs['ti']
    parse_info = ti.xcom_pull(task_ids='parse_and_save_dataframes_task')
    
    if not parse_info or not parse_info.get('files'):
        logging.warning("No hay archivos procesados para combinar.")
        return
        
    processed_files = parse_info['files']
    raw_dir = parse_info['raw_dir']
    processed_dir = parse_info['processed_dir']
    
    logging.info(f">>> TAREA 4: CONSOLIDACIÓN FINAL ({len(processed_files)} dataframes)")
    
    all_dfs = []
    for f in processed_files:
        pkl_path = f['processed_pkl_path']
        try:
            df = pd.read_pickle(pkl_path)
            all_dfs.append(df)
            logging.info(f"  ✓ Cargado: {f['name']} (shape: {df.shape})")
        except Exception as e:
            logging.error(f"  ✗ Error leyendo Pickle {pkl_path}: {e}")
            
    if all_dfs:
        logging.info("Uniendo DataFrames...")
        combined_df = pd.concat(all_dfs, ignore_index=True)
        logging.info(f"✅ DataFrame unificado final generado. Dimensiones: {combined_df.shape}")
        
        base_path = os.path.dirname(os.path.abspath(__file__))
        output_dir = os.path.join(os.path.dirname(base_path), 'DATA', 'evaluacion_inicial', 'consolidados')
        logging.info(f"    [INIT] output_dir establecido en: {output_dir}")
        try:
            logging.info(f"    [ACCION] Intentando crear directorio {output_dir}...")
            os.makedirs(output_dir, exist_ok=True)
            logging.info(f"    [OK] Directorio output_dir verificado/creado: {output_dir}")
        except Exception as e:
            logging.error(f"    [ERROR] No se pudo crear el directorio para consolidados {output_dir}: {e}")
            raise

        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        output_file = os.path.join(output_dir, f'evaluacion_inicial_combined_{timestamp}.xlsx')
        logging.info(f"    [ACCION] Guardando archivo consolidado en {output_file}...")
        try:
            combined_df.to_excel(output_file, index=False)
            logging.info(f"    [OK] Archivo Excel guardado con exito en: {output_file}")
        except Exception as e:
            logging.error(f"    [ERROR] Fallo al guardar archivo consolidado a Excel: {e}")
            raise
        logging.info(f"✅ Archivo consolidado exportado a: {output_file}")
    else:
        logging.warning("No se pudieron combinar los dataframes.")
        
    logging.info(">>> LIMPIEZA DE DIRECTORIOS TEMPORALES")
    if os.path.exists(processed_dir):
        try:
            shutil.rmtree(processed_dir)
            logging.info(f"  ✓ Borrado temporal de procesamiento: {processed_dir}")
        except Exception as e:
            logging.warning(f"  ✗ Error borrando {processed_dir}: {e}")
            
    logging.info(f"  ℹ️  Los archivos originales descargados se mantienen en: {raw_dir}")
    logging.info(">>> PIPELINE COMBINE COMPLETADO EXITOSAMENTE")

def t5_upload_to_postgres_task(**kwargs):
    logging.info(">>> TAREA 5: CARGA A POSTGRES (ACYGDB)")
    base_path = os.path.dirname(os.path.abspath(__file__))
    output_dir = os.path.join(os.path.dirname(base_path), 'DATA', 'evaluacion_inicial', 'consolidados')
    
    logging.info(f"    [INIT] Directorio donde se buscaran consolidados: {output_dir}")
    if not os.path.exists(output_dir):
        logging.warning(f"El directorio {output_dir} no existe. Fin.")
        return
        
    files = [f for f in os.listdir(output_dir) if f.startswith('evaluacion_inicial_combined') and f.endswith('.xlsx')]
    if not files:
        logging.warning("No hay archivos consolidados para cargar.")
        return
        
    latest_file = sorted(files)[-1]
    file_path = os.path.join(output_dir, latest_file)
    logging.info(f"Cargando archivo: {latest_file}")
    
    try:
        df = pd.read_excel(file_path)
        hook = PostgresHook(postgres_conn_id='ACYGDB')
        engine = hook.get_sqlalchemy_engine()
        
        # Limpiar nombres de columnas para Postgres
        def clean_col(col):
            c = str(col).lower()
            c = c.replace(' ', '_').replace(',', '')
            c = c.replace('á', 'a').replace('é', 'e').replace('í', 'i').replace('ó', 'o').replace('ú', 'u').replace('ñ', 'n')
            return c
        df.columns = [clean_col(c) for c in df.columns]

        table_name = 'evaluacion_inicial_consolidado'
        logging.info(f"    [ACCION] Subiendo {len(df)} filas y {len(df.columns)} columnas a Postgres, tabla: {table_name}")
        
        df.to_sql(table_name, engine, if_exists='replace', index=False)
        logging.info("    [ÉXITO] Datos cargados correctamente en Postgres mediante to_sql.")
        logging.info(">>> PIPELINE COMPLETO FINALIZADO EXITOSAMENTE")
    except Exception as e:
        logging.error(f"    [ERROR CRITICO] Fallo general cargando a Postgres en tarea 5: {e}")
        raise e

# ============================================================================
# DEFINICIÓN DEL DAG
# ============================================================================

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
    'dag_automatizacion_evaluacion_inicial',
    default_args=default_args,
    description='DAG granular para procesar evaluación inicial desde Google Drive',
    schedule_interval=timedelta(days=1),
    catchup=False,
)

t1_discover = PythonOperator(
    task_id='discover_evaluacion_files_task',
    python_callable=t1_discover_evaluacion_files_task,
    dag=dag,
)

t2_download = PythonOperator(
    task_id='download_files_task',
    python_callable=t2_download_files_task,
    dag=dag,
)

t3_parse = PythonOperator(
    task_id='parse_and_save_dataframes_task',
    python_callable=t3_parse_and_save_dataframes_task,
    dag=dag,
)

t4_combine = PythonOperator(
    task_id='combine_and_export_task',
    python_callable=t4_combine_and_export_task,
    dag=dag,
)

t5_upload = PythonOperator(
    task_id='upload_to_postgres_task',
    python_callable=t5_upload_to_postgres_task,
    dag=dag,
)

# Secuencia de ejecución
t1_discover >> t2_download >> t3_parse >> t4_combine >> t5_upload
\