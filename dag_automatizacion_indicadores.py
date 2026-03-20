from datetime import datetime, timedelta
import logging
import re
import unicodedata
import pandas as pd
import io
import difflib
import tempfile
import os
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.google.common.hooks.base_google import GoogleBaseHook
from googleapiclient.discovery import build
from googleapiclient.http import MediaIoBaseDownload

# ============================================================================
# HELPER FUNCTIONS
# ============================================================================

def normalize_text(text):
    """Normalize text by removing accents and converting to lowercase."""
    return unicodedata.normalize('NFD', text.lower()).encode('ascii', 'ignore').decode('ascii')

def is_indicadores_folder(name):
    """
    Check if a folder name matches 'Indicadores Restructura' pattern.
    Must contain ALL of: 'indicadores', 'estructura', 'proceso', 'resultado'
    """
    normalized = normalize_text(name)
    keywords = ['indicadores', 'estructura', 'proceso', 'resultado']
    return all(keyword in normalized for keyword in keywords)

def is_relevant_file(filename):
    """
    Check if a filename is relevant.
    For this process, we rely mainly on the folder structure, but valid Excel extensions are required.
    """
    return filename.lower().endswith(('.xlsx', '.xls', '.xlsm'))

def is_relevant_folder_for_exploration(folder_name, current_depth):
    """
    Determina si una carpeta debe ser explorada basándose en la estructura de rutas esperada.
    
    ESTRUCTURA DE RUTA (PATH PATTERN):
    Nivel 0: Mi unidad > Sistemas de Gestión de Clientes (Raíz)
    Nivel 1: Activos
    Nivel 2: [NOMBRE CLIENTE]
    Nivel 3: [Carpeta Indicadores] O [Carpeta Año]
    Nivel 4: [Carpeta Año] O [Carpeta Indicadores]
    """
    norm_name = normalize_text(folder_name)
    
    # Nivel 0: Debe ser "Sistemas de Gestión de Clientes" (Raíz de exploración)
    if current_depth == 0:
        return 'sistemas' in norm_name and 'gestion' in norm_name and 'clientes' in norm_name
    
    # Nivel 1: Debe ser "Activos"
    if current_depth == 1:
        return norm_name == 'activos'
    
    # Nivel 2: Carpetas de Clientes (se omiten carpetas genéricas del sistema)
    if current_depth == 2:
        skip_words = ['sgsst', 'sg-sst', 'otras', 'temporal', 'borradores']
        return not any(word in norm_name for word in skip_words)
    
    # Nivel 3: Puede ser carpeta de 'Indicadores' O carpeta de 'Año'
    # Ejemplo A: Cliente > Indicadores... > Año
    # Ejemplo B: Cliente > Año > Indicadores...
    if current_depth == 3:
        is_year = bool(re.match(r'^\d{4}$', folder_name))
        is_ind = is_indicadores_folder(folder_name)
        return is_year or is_ind
    
    # Nivel 4: Debe ser el complemento del Nivel 3
    if current_depth == 4:
        is_year = bool(re.match(r'^\d{4}$', folder_name))
        is_ind = is_indicadores_folder(folder_name)
        return is_year or is_ind
    
    # Beyond level 4, don't explore further
    return False

def read_indicadores_df(file_path):
    """
    Read indicadores DataFrame from Excel file.
    Looks for "INDICADORES DE RESTRUCTURA PROCESO Y RESULTADO (HOJA REGISTRO DE VARIABLES)"
    or close matches, and reads from row 8 (header=7).
    """
    target_sheet = "INDICADORES DE RESTRUCTURA PROCESO Y RESULTADO (HOJA REGISTRO DE VARIABLES)"

    try:
        excel_file = pd.ExcelFile(file_path)
        sheet_names = excel_file.sheet_names
        
        # Helper for normalized comparison
        def normalize_sheet(name):
            return unicodedata.normalize('NFD', str(name).lower()).encode('ascii', 'ignore').decode('ascii').strip()
        
        match = None
        norm_sheet_names = {normalize_sheet(s): s for s in sheet_names}
        
        # 1. Exact match (Normalized)
        target_norm = normalize_sheet(target_sheet)
        if target_norm in norm_sheet_names:
            return pd.read_excel(file_path, sheet_name=norm_sheet_names[target_norm], header=7), None

        # 2. Semantic/Keyword Match (Most important part)
        # We look for sheets that contain meaningful combinations of keywords
        for norm_name, real_name in norm_sheet_names.items():
            # Scenario A: "Registro de variables" (High confidence)
            if 'registro' in norm_name and 'variables' in norm_name:
                match = real_name
                break
            
            # Scenario B: "Matriz objetivos metas" (High confidence)
            if 'matriz' in norm_name and 'objetivos' in norm_name:
                match = real_name
                break
            
            # Scenario C: "Indicadores" AND "Restructura"
            if 'indicadores' in norm_name and 'restructura' in norm_name:
                match = real_name
                break

        # 3. Fuzzy Match (Fallback)
        if not match:
            # Look for "indicadores" loose match but be careful not to pick summary tables
            # We prefer longer names that are likely to be the main sheet
            candidates = [s for s in sheet_names if 'indicadores' in normalize_sheet(s)]
            if candidates:
                # Pick the longest one containing 'indicadores' as it's likely the full title
                match = max(candidates, key=len)
            else:
                # Last resort: difflib
                matches = difflib.get_close_matches(target_sheet, sheet_names, n=1, cutoff=0.4)
                if matches:
                    match = matches[0]
        
        if match:
            logging.info(f"    ✓ Found relevant sheet (fuzzy match): '{match}'")
            df = pd.read_excel(file_path, sheet_name=match, header=7)
            logging.info(f"    ✓ Successfully read sheet '{match}' from {os.path.basename(file_path)}")
            return df, None
        else:
            msg = f"No suitable sheet found. Available: {', '.join(sheet_names)}"
            logging.error(f"    ✗ {msg}")
            return None, msg
            
    except Exception as e:
        msg = f"Error loading file: {str(e)}"
        logging.error(f"    ✗ {msg}")
        return None, msg

def download_file_from_drive(service, file_id, destination_path):
    """Download a file from Google Drive to local path."""
    try:
        request = service.files().get_media(fileId=file_id)
        
        with open(destination_path, 'wb') as fh:
            downloader = MediaIoBaseDownload(fh, request)
            done = False
            while not done:
                status, done = downloader.next_chunk()
                if status:
                    logging.debug(f"      Download progress: {int(status.progress() * 100)}%")
        
        logging.info(f"    ✓ Downloaded file to {destination_path}")
        return True
    except Exception as e:
        logging.error(f"    ✗ Error downloading file {file_id}: {e}")
        return False

# ============================================================================
# MAIN PROCESSING FUNCTION
# ============================================================================

def list_and_process_indicadores_files():
    """
    Main function to discover, download, and process Indicadores files from Google Drive.
    """
    try:
        logging.info("=================================================================================")
        logging.info(">>> STEP 1: Starting Indicadores Discovery and Processing")
        logging.info("=================================================================================")
        
        # --- STEP 2: Get Credentials ---
        logging.info(">>> STEP 2: Getting Credentials...")
        gcp_hook = GoogleBaseHook(gcp_conn_id='google_cloud_default')
        #gcp_hook = GoogleBaseHook(gcp_conn_id='google_automatizaciones')
        
        creds = gcp_hook.get_credentials()
        
        logging.info("    [INFO] Applying explicit Drive scopes to credentials...")
        if hasattr(creds, 'with_scopes'):
            creds = creds.with_scopes(['https://www.googleapis.com/auth/drive'])
        
        logging.info("    [SUCCESS] Credentials prepared.")
        
        # --- STEP 3: Build Google Drive Service ---
        logging.info(">>> STEP 3: Building Google Drive Service (v3)...")
        service = build('drive', 'v3', credentials=creds)
        logging.info("    [SUCCESS] Service built successfully.")
        
        # --- STEP 4: Recursive File Discovery ---
        logging.info(">>> STEP 4: Executing API Query to discover files...")
        logging.info("    Starting OPTIMIZED recursive file discovery...")
        
        # Definición del patrón de búsqueda
        logging.info("    Only exploring: Sistemas > Activos > Clients > [Indicadores/Year] > [Year/Indicadores]")
        
        def get_full_path(file_id, current_path=None):
            """Recursively build full path for a file/folder."""
            if current_path is None:
                current_path = []
            
            try:
                file_obj = service.files().get(fileId=file_id, fields='id, name, parents').execute()
                current_path.append(file_obj.get('name', 'Unknown'))
                
                parents = file_obj.get('parents', [])
                if not parents:
                    return "/" + "/".join(reversed(current_path))
                
                return get_full_path(parents[0], current_path)
            except Exception as e:
                logging.error(f"    [ERROR] Failed to get path for {file_id}: {e}")
                return "/" + "/".join(reversed(current_path))
        
        def list_files_recursively(folder_id=None, all_items=None, current_depth=0, path_context=""):
            """Recursively list files and folders from Google Drive."""
            if all_items is None:
                all_items = []
            
            if current_depth > 5:
                return all_items
            
            if folder_id:
                query = f"'{folder_id}' in parents and trashed = false"
            else:
                query = "trashed = false"
            
            page_token = None
            while True:
                try:
                    response = service.files().list(
                        q=query,
                        fields="nextPageToken, files(id, name, mimeType, parents)",
                        pageSize=1000,
                        pageToken=page_token
                    ).execute()
                    
                    files = response.get('files', [])
                    # OPTIMIZATION: Inject path context to avoid API calls later
                    for f in files:
                        f['__path_context'] = path_context
                    all_items.extend(files)
                    
                    for file in files:
                        if file.get('mimeType') == 'application/vnd.google-apps.folder':
                            folder_name = file.get('name', '')
                            
                            if current_depth == 0:
                                logging.info(f"    [ROOT FOLDER FOUND] '{folder_name}' - Checking relevance...")
                            
                            if is_relevant_folder_for_exploration(folder_name, current_depth):
                                new_path = f"{path_context}/{folder_name}" if path_context else folder_name
                                logging.info(f"    [EXPLORING] Depth {current_depth + 1}: {new_path}")
                                list_files_recursively(
                                    file['id'], 
                                    all_items, 
                                    current_depth + 1,
                                    new_path
                                )
                            else:
                                if current_depth == 0:
                                    logging.info(f"    [SKIPPED] '{folder_name}' - Does not match 'Sistemas de Gestión de Clientes'")
                    
                    page_token = response.get('nextPageToken')
                    if not page_token:
                        break
                        
                except Exception as e:
                    logging.error(f"    [ERROR] Failed to list files in folder {folder_id}: {e}")
                    break
            
            return all_items
        
        items = list_files_recursively()
        logging.info(f"    [SUCCESS] Discovery completed. Found {len(items)} total items.")
        
        # --- STEP 5: Process Files ---
        logging.info(">>> STEP 5: Processing Files - Filtering and downloading Indicadores files...")
        logging.info("---------------------------------------------------------------------------------")
        
        structured_data = {}
        temp_dir = tempfile.mkdtemp(prefix='indicadores_')
        logging.info(f"    [INFO] Created temporary directory: {temp_dir}")
        
        for item in items:
            mime_type = item.get('mimeType', '')
            if 'folder' in mime_type:
                continue
                
            name = item.get('name', '')
            
            if not is_relevant_file(name):
                continue
            
            # OPTIMIZATION: Use injected path or fallback
            if '__path_context' in item:
                full_path = f"{item['__path_context']}/{item['name']}"
            else:
                full_path = get_full_path(item['id'], [])
            
            norm_path = normalize_text(full_path)
            
            # Check if path contains Indicadores folder
            # Verify if direct parent is Indicadores OR if path contains it
            path_parts = full_path.split('/')
            has_indicadores = any(is_indicadores_folder(part) for part in path_parts)
            
            if not has_indicadores:
                continue
            
            # Extract client and year from path
            parts = [p for p in full_path.split('/') if p]
            
            client_name = None
            year_found = None
            
            try:
                activos_idx = next(i for i, p in enumerate(parts) if normalize_text(p) == 'activos')
                if activos_idx + 1 < len(parts):
                    client_name = parts[activos_idx + 1]
            except StopIteration:
                logging.warning(f"    [WARN] Could not find 'Activos' in path: {full_path}")
                continue
            
            for part in parts:
                if re.match(r'^\d{4}$', part) and int(part) >= 2024:
                    year_found = part
                    break
            
            if not client_name:
                continue
            
            if client_name not in structured_data:
                structured_data[client_name] = {
                    'years': set(),
                    'files': [],
                    'dataframes': []
                }
            
            temp_file_path = os.path.join(temp_dir, f"{client_name}_{year_found or 'no_year'}_{name}")
            
            logging.info(f"    [PROCESSING] {client_name} - {year_found or 'No Year'} - {name}")
            
            if download_file_from_drive(service, item['id'], temp_file_path):
                # Read DataFrame
                df, error_reason = read_indicadores_df(temp_file_path)
                
                if df is not None:
                    # Add metadata columns
                    df['_client'] = client_name
                    df['_year'] = year_found or 'Unknown'
                    df['_file'] = name
                    
                    structured_data[client_name]['dataframes'].append(df)
                    structured_data[client_name]['files'].append({
                        'name': name,
                        'year': year_found or 'NO_YEAR',
                        'path': full_path,
                        'status': 'SUCCESS',
                        'reason': ''
                    })
                    
                    if year_found:
                        structured_data[client_name]['years'].add(year_found)
                    
                    logging.info(f"    ✓ Successfully processed file")
                else:
                    structured_data[client_name]['files'].append({
                        'name': name,
                        'year': year_found or 'NO_YEAR',
                        'path': full_path,
                        'status': 'FAILED',
                        'reason': error_reason
                    })
                    logging.warning(f"    ✗ Failed to read DataFrame: {error_reason}")
                
                try:
                    os.remove(temp_file_path)
                except:
                    pass
            else:
                 structured_data[client_name]['files'].append({
                    'name': name,
                    'year': year_found or 'NO_YEAR',
                    'path': full_path,
                    'status': 'FAILED',
                    'reason': 'Download from Drive failed'
                })
        
        # --- STEP 6: Combine DataFrames ---
        logging.info("")
        logging.info(">>> STEP 6: Combining DataFrames...")
        
        all_dfs = []
        for client, data in structured_data.items():
            all_dfs.extend(data['dataframes'])
        
        if all_dfs:
            combined_df = pd.concat(all_dfs, ignore_index=True)
            
            buffer = io.StringIO()
            combined_df.info(buf=buffer)
            info_str = buffer.getvalue()
            
            logging.info(f"    [SUCCESS] Combined DataFrame shape: {combined_df.shape}")
            logging.info(f"    [INFO] Combined DataFrame info:")
            for line in info_str.split('\n'):
                if line.strip():
                    logging.info(f"      {line}")
            
            output_dir = '/opt/airflow/DATA/resultados'
            os.makedirs(output_dir, exist_ok=True)
            output_file = os.path.join(output_dir, 'indicadores_combined.xlsx')
            
            combined_df.to_excel(output_file, index=False)
            logging.info(f"    [SUCCESS] Combined DataFrame exported to {output_file}")
        else:
            logging.warning("    [WARN] No dataframes were loaded from any files.")
        
        # --- STEP 7: Reporting ---
        logging.info("")
        logging.info("=================================================================================")
        logging.info(">>> REPORT: Indicadores Discovery and Processing")
        logging.info("=================================================================================")
        
        if not structured_data:
            logging.warning("❌ NO Indicadores files found!")
        else:
            logging.info(f"✅ Found {len(structured_data)} client(s) with Indicadores files")
            logging.info("")
            
            for client, data in sorted(structured_data.items()):
                years = sorted(data['years']) if data['years'] else []
                logging.info(f"📁 CLIENT: {client}")
                logging.info(f"   Years found: {', '.join(years) if years else 'No years detected'}")
                logging.info(f"   Files processed: {len(data['files'])}")
                logging.info(f"   DataFrames loaded: {len(data['dataframes'])}")
                logging.info("")
                
                if data['files']:
                    for file_info in data['files']:
                        year_label = file_info['year']
                        file_name = file_info['name']
                        status = file_info['status']
                        
                        if status == 'SUCCESS':
                            logging.info(f"   ✓  [Year {year_label}] {file_name}")
                        else:
                            logging.warning(f"   ✗  [Year {year_label}] {file_name} - {status}")
                
                logging.info("   " + "-" * 77)
            
            # Summary Table
            logging.info("")
            logging.info("=" * 100)
            logging.info(">>> SUMMARY TABLE: Indicadores Files by Client and Year")
            logging.info("=" * 100)
            logging.info("")
            
            logging.info(f"{'CLIENT':<35} | {'YEAR':<6} | {'FILE':<40} | {'STATUS':<10} | {'REASON':<50}")
            logging.info("-" * 150)
            
            summary_entries = []
            for client, data in structured_data.items():
                if data['files']:
                    for file_info in data['files']:
                        summary_entries.append({
                            'client': client,
                            'year': file_info['year'],
                            'file': file_info['name'],
                            'status': file_info['status'],
                            'reason': file_info.get('reason', '')
                        })
            
            summary_entries.sort(key=lambda x: (x['client'], x['year'] if x['year'] != 'NO_YEAR' else '0000'))
            
            for entry in summary_entries:
                year_display = entry['year'] if entry['year'] != 'NO_YEAR' else '⚠️ N/A'
                file_display = entry['file'][:37] + '...' if len(entry['file']) > 40 else entry['file']
                status_display = '✓ OK' if entry['status'] == 'SUCCESS' else '✗ FAIL'
                reason_display = entry['reason'][:47] + '...' if len(entry['reason']) > 50 else entry['reason']
                logging.info(f"{entry['client']:<35} | {year_display:<6} | {file_display:<40} | {status_display:<10} | {reason_display:<50}")
            
            logging.info("-" * 150)
            logging.info(f"TOTAL FILES FOUND: {len(summary_entries)}")
            logging.info(f"TOTAL DATAFRAMES LOADED: {len(all_dfs)}")
            logging.info("=" * 100)
        
        try:
            import shutil
            shutil.rmtree(temp_dir)
            logging.info(f"    [INFO] Cleaned up temporary directory: {temp_dir}")
        except Exception as e:
            logging.warning(f"    [WARN] Could not clean up temp directory: {e}")
        
        logging.info("")
        logging.info(">>> COMPLETED: Discovery and processing finished.")
        logging.info("=================================================================================")
    
    except Exception as e:
        logging.error("!!! CRITICAL ERROR: An unexpected error occurred.")
        logging.error(e)
        raise e

# ============================================================================
# DAG DEFINITION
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
    'dag_automatizacion_indicadores',
    default_args=default_args,
    description='DAG para procesar indicadores de restructura proceso y resultado desde Google Drive',
    schedule_interval=timedelta(days=1),
    catchup=False,
)

process_indicadores_task = PythonOperator(
    task_id='list_and_process_indicadores_files',
    python_callable=list_and_process_indicadores_files,
    dag=dag,
)
