from datetime import datetime, timedelta
import logging
import re
import unicodedata
import pandas as pd
from airflow.providers.postgres.hooks.postgres import PostgresHook
import os
from airflow.utils.dates import days_ago
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.google.common.hooks.base_google import GoogleBaseHook
from googleapiclient.discovery import build
import io
import googleapiclient.http
from airflow.models import Variable

# Define default arguments
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,                    # Try twice
    'retry_delay': timedelta(seconds=30), # Wait 30s between retries (fail faster for debugging)
}

# --- CONFIGURATION ---
BASE_PATH = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.join(os.path.dirname(BASE_PATH), 'DATA', 'plan_de_trabajo')
CONSOLIDATED_DIR = os.path.join(DATA_DIR, 'consolidados')

def log_start(**kwargs):
    logging.info(">>> STARTING DAG: automatizacion_plan_anual_de_trabajo")
    logging.info(f"    Target Data Directory: {DATA_DIR}")

def log_end(**kwargs):
    logging.info(">>> FINISHED DAG: automatizacion_plan_anual_de_trabajo")

def check_drive_access(**kwargs):
    """
    Task to verify credentials, check if folders are visible, and perform a quick search
    to see if there are files matching the 'plan anual' and 'trabajo' criteria.
    """
    logging.info("=================================================================================")
    logging.info(">>> STEP 1: Verifying Credentials and Drive Access")
    logging.info("=================================================================================")
    
    try:
        hook = GoogleBaseHook(gcp_conn_id='googleautomatizaciones')
        creds = hook.get_credentials()
        target_scopes = ['https://www.googleapis.com/auth/drive']
        if hasattr(creds, 'with_scopes'):
            creds = creds.with_scopes(target_scopes)
            
        service = build('drive', 'v3', credentials=creds, cache_discovery=False)
        logging.info("    [SUCCESS] Credentials are VALID. Service built successfully.")
        
        # 1. Check if ANY folder is visible
        logging.info(">>> Checking for visible folders...")
        test_response = service.files().list(
            q="mimeType='application/vnd.google-apps.folder' and trashed = false",
            fields="files(id, name)",
            pageSize=10
        ).execute()
        
        folders = test_response.get('files', [])
        if folders:
            logging.info(f"    [SUCCESS] Drive is accessible. Found {len(folders)} visible folders (showing up to 10):")
            for f in folders:
                logging.info(f"      - {f.get('name')}")
        else:
            logging.warning("    [WARNING] No folders are visible in Drive. Ensure the service account has access permissions.")
            
        # 2. Check if ANY file/folder matches the criteria (Plan Anual de Trabajo)
        logging.info(">>> Checking if there are files/folders matching criteria (plan, trabajo, anual)...")
        search_query = "(name contains 'plan' or name contains 'trabajo' or name contains 'anual') and trashed = false"
        criteria_response = service.files().list(
            q=search_query,
            fields="files(id, name, mimeType)",
            pageSize=10
        ).execute()
        
        criteria_items = criteria_response.get('files', [])
        if criteria_items:
            logging.info(f"    [SUCCESS] Found {len(criteria_items)} items matching basic criteria (showing up to 10):")
            for item in criteria_items:
                item_type = "Folder" if item.get('mimeType') == 'application/vnd.google-apps.folder' else "File"
                logging.info(f"      - [{item_type}] {item.get('name')}")
        else:
            logging.warning("    [WARNING] No files or folders matching 'plan', 'trabajo' or 'anual' were found.")

    except Exception as e:
        logging.error(f"    [CRITICAL FAILURE] Verification failed: {e}")
        raise e

def normalize_text(text):
    return unicodedata.normalize('NFD', text.lower()).encode('ascii', 'ignore').decode('ascii')

def sanitize_filename(name):
    """Sanitize filename: lowercase, replace spaces with underscores, remove special chars."""
    name = normalize_text(name)
    name = re.sub(r'[^\w\s-]', '', name)
    return re.sub(r'[-\s]+', '_', name).strip('-_')

def list_and_download_drive_files(**kwargs):
    """
    Connects to Google Drive, discovers relevant files, and downloads them locally.
    Does NOT consolidate or upload to DB yet.
    """
    try:
        logging.info("=================================================================================")
        logging.info(">>> STEP 2: Starting Google Drive Discovery & Download")
        logging.info("=================================================================================")

        # Ensure directories exist
        os.makedirs(DATA_DIR, exist_ok=True)
        os.makedirs(CONSOLIDATED_DIR, exist_ok=True)
        logging.info(f"    [SETUP] Ensured directory exists: {DATA_DIR}")
        logging.info(f"    [SETUP] Ensured directory exists: {CONSOLIDATED_DIR}")

        # 1. Credentials with Scopes
        logging.info(">>> Getting Credentials...")
        try:
            #hook = GoogleBaseHook(gcp_conn_id='google_cloud_default')
            hook = GoogleBaseHook(gcp_conn_id='googleautomatizaciones')

            creds = hook.get_credentials()
            
            target_scopes = ['https://www.googleapis.com/auth/drive']
            
            if hasattr(creds, 'with_scopes'):
                logging.info("    [INFO] Applying explicit Drive scopes to credentials...")
                creds = creds.with_scopes(target_scopes)
            else:
                logging.warning("    [WARNING] Credentials object does not support .with_scopes(). Using as is.")

            logging.info("    [SUCCESS] Credentials prepared.")
        except Exception as e:
            logging.error(f"    [FAILURE] Failed to get credentials: {e}")
            raise e

        # 2. Build Service
        service = build('drive', 'v3', credentials=creds, cache_discovery=False)
        logging.info("    [SUCCESS] Service built successfully.")

        # 3. Directed Discovery Logic
        def find_folders(parent_id, name_condition=None):
            """Returns a list of folders under parent_id matching name_condition."""
            query = f"'{parent_id}' in parents and mimeType='application/vnd.google-apps.folder' and trashed=false"
            if parent_id is None:
                query = "mimeType='application/vnd.google-apps.folder' and trashed=false and 'root' in parents"
                
            folders = []
            page_token = None
            while True:
                response = service.files().list(
                    q=query,
                    fields="nextPageToken, files(id, name, parents)",
                    pageSize=1000,
                    pageToken=page_token
                ).execute()
                
                for f in response.get('files', []):
                    if name_condition is None:
                        folders.append(f)
                    elif name_condition(normalize_text(f.get('name', ''))):
                        folders.append(f)
                        
                page_token = response.get('nextPageToken')
                if not page_token:
                    break
            return folders

        def get_all_contents(folder_id):
            """Recursively gets all files (not folders) under a specific folder."""
            all_files = []
            
            def recurse(current_id):
                query = f"'{current_id}' in parents and trashed=false"
                page_token = None
                while True:
                    try:
                        response = service.files().list(
                            q=query,
                            fields="nextPageToken, files(id, name, mimeType, parents)",
                            pageSize=1000,
                            pageToken=page_token
                        ).execute()
                        
                        items = response.get('files', [])
                        
                        for item in items:
                            if item.get('mimeType') == 'application/vnd.google-apps.folder':
                                recurse(item['id'])
                            else:
                                all_files.append(item)
                                
                        page_token = response.get('nextPageToken')
                        if not page_token:
                            break
                    except Exception as e:
                        logging.error(f"    [ERROR] Failed to list contents of {current_id}: {e}")
                        break
            
            recurse(folder_id)
            return all_files
            
        logging.info("    Starting targeted folder discovery...")
        
        # Level 1: Find root 'Sistemas de Gestion Clientes'
        def is_root_folder(norm_name):
            return 'sistemas' in norm_name and 'gestion' in norm_name and 'clientes' in norm_name
            
        # We start searching from 'root' or anywhere if not explicitly in root
        # If it's a shared drive, we might not find it in 'root'. 
        # A broader search just for the specific folder name is safer for the entry point.
        logging.info("    Looking for root folder: 'Sistemas de Gestion Clientes'...")
        root_query = "mimeType='application/vnd.google-apps.folder' and name contains 'Sistemas' and name contains 'Clientes' and trashed=false"
        root_response = service.files().list(q=root_query, fields="files(id, name)").execute()
        potential_roots = root_response.get('files', [])
        
        root_folders = [f for f in potential_roots if is_root_folder(normalize_text(f.get('name', '')))]
        
        if not root_folders:
            logging.error("    [FAILURE] Could not find root folder matching 'Sistemas de Gestion Clientes'.")
            return
            
        root_folder_id = root_folders[0]['id']
        logging.info(f"    [SUCCESS] Found root folder: {root_folders[0]['name']} (ID: {root_folder_id})")

        # Level 2: Find 'Activos'
        def is_activos_folder(norm_name):
            return norm_name == 'activos'
            
        activos_folders = find_folders(root_folder_id, is_activos_folder)
        if not activos_folders:
            logging.error(f"    [FAILURE] Could not find 'Activos' folder under root.")
            return
            
        activos_folder_id = activos_folders[0]['id']
        logging.info(f"    [SUCCESS] Found 'Activos' folder: {activos_folders[0]['name']} (ID: {activos_folder_id})")
        
        # Level 3: Find Clients
        client_folders = find_folders(activos_folder_id)
        logging.info(f"    [SUCCESS] Found {len(client_folders)} client folders under 'Activos'.")
        
        # We need a minimum year from Airflow variable, default 2026.
        try:
            min_year = int(Variable.get('min_year_plan_trabajo', default_var=2026))
        except (ValueError, TypeError):
            logging.warning("    [WARNING] Could not parse 'min_year_plan_trabajo' variable. Using default 2026.")
            min_year = 2026

        def is_valid_year_folder(norm_name):
            if re.match(r'^\d{4}$', norm_name):
                year = int(norm_name)
                return year >= min_year
            return False

        def is_plan_folder_robust(norm_name):
            return 'plan' in norm_name and 'trabajo' in norm_name

        files_to_download = []

        # Level 4: Get year folders under each client
        logging.info(f"    --- Finding year folders >= {min_year} under each client ---")
        for client in client_folders:
            client_name = client.get('name', 'Unknown')
            client_id = client['id']
            logging.info(f"    >> Client: {client_name}")
            
            year_folders = find_folders(client_id, is_valid_year_folder)
            
            for y_folder in year_folders:
                year_name = y_folder.get('name', '')
                logging.info(f"       > Year: {year_name}")
                
                # Level 5: Find 'plan anual de trabajo' folder
                plan_folders = find_folders(y_folder['id'], is_plan_folder_robust)
                
                for p_folder in plan_folders:
                    p_folder_name = p_folder.get('name', '')
                    logging.info(f"         > Plan Folder: {p_folder_name}")
                    
                    # Level 6: Find Excel files inside this plan folder
                    query = f"'{p_folder['id']}' in parents and mimeType != 'application/vnd.google-apps.folder' and trashed=false"
                    try:
                        resp = service.files().list(q=query, fields="files(id, name, mimeType)").execute()
                        files_in_plan = resp.get('files', [])
                        
                        for file_item in files_in_plan:
                            f_name = file_item.get('name', '')
                            if f_name.endswith(('.xlsx', '.xls', '.xlsm')):
                                norm_f_name = normalize_text(f_name)
                                excluded_filenames = [
                                    'simulacro', 'evacuacion', 'emergencia', 'vulnerabilidad',
                                    'saneamiento', 'etiqueta', 'seguridad social', 'planilla',
                                    'educacion virtual', 'capacitacion', 'brigada', 'induccion'
                                ]
                                if any(excluded in norm_f_name for excluded in excluded_filenames):
                                    logging.info(f"           [SKIP] Excluded pattern in filename: {f_name}")
                                    continue
                                
                                logging.info(f"           [FOUND] {f_name}")
                                files_to_download.append({
                                    'id': file_item['id'],
                                    'name': f_name,
                                    'client': client_name,
                                    'year': year_name
                                })
                    except Exception as e:
                        logging.error(f"           [ERROR] Failed to list files in plan folder {p_folder_name}: {e}")

        # 5. Download Files Locally
        logging.info(f">>> STEP 3: Downloading {len(files_to_download)} files to local storage...")
        logging.info("---------------------------------------------------------------------------------")
        
        count = 0
        for file_info in files_to_download:
            try:
                # Generate Local Filename
                # Format: {cliente}_{year}_plan_de_trabajo.xlsx
                safe_client = sanitize_filename(file_info['client'])
                safe_year = file_info['year']
                extension = file_info['name'].rsplit('.', 1)[1] if '.' in file_info['name'] else 'xlsx'
                
                local_filename = f"{safe_client}_{safe_year}_plan_de_trabajo.{extension}"
                local_path = os.path.join(DATA_DIR, local_filename)
                
                logging.info(f"    Downloading: {file_info['name']}")
                logging.info(f"    To: {local_path}")
                
                request = service.files().get_media(fileId=file_info['id'])
                with open(local_path, "wb") as fh:
                    downloader = googleapiclient.http.MediaIoBaseDownload(fh, request)
                    done = False
                    while not done:
                        status, done = downloader.next_chunk()
                
                count += 1
                logging.info("    [OK] Download complete.")

            except Exception as e:
                logging.error(f"    [ERROR] Failed to download {file_info['name']}: {e}")

        logging.info("---------------------------------------------------------------------------------")
        logging.info(f">>> Download Summary: {count}/{len(files_to_download)} files downloaded successfully.")

    except Exception as e:
        logging.error("!!! CRITICAL ERROR: An unexpected error occurred.")
        logging.error(e)
        raise e

def detectar_header_row(file_path):
    """
    Reads the first 15 rows of an Excel file without header assumptions.
    Prints a preview to logs for manual inspection.
    """
    try:
        logging.info(f"    [INSPECTING] {os.path.basename(file_path)}")
        # Read header=None to see raw structure
        df_preview = pd.read_excel(file_path, header=None, nrows=15)
        
        # Log basic info
        logging.info(f"      Shape: {df_preview.shape}")
        logging.info("      First 5 rows preview:")
        
        # Convert to string and log line by line to ensure readability in Airflow logs
        preview_str = df_preview.head(5).to_string()
        for line in preview_str.split('\n'):
            logging.info(f"      {line}")
            
    except Exception as e:
        logging.error(f"      [ERROR] Inspecting file failed: {e}")

def listar_archivos_descargados(**kwargs):
    """
    Lists all files in the DATA directory (excluding 'consolidados').
    Logs metadata: Name, Size, inferred Client/Year (from filename).
    Calls `detectar_header_row` for diagnostics.
    """
    logging.info(">>> STEP 4: Listing and Inspecting Downloaded Files")
    logging.info(f"    Source Directory: {DATA_DIR}")
    
    if not os.path.exists(DATA_DIR):
        logging.warning("    Directory does not exist. Skipping.")
        return

    files = [f for f in os.listdir(DATA_DIR) 
             if os.path.isfile(os.path.join(DATA_DIR, f)) 
             and not f.startswith('~') # Ignore temporary open files
             and not f.startswith('.')]
    
    if not files:
        logging.warning("    No files found in local directory.")
        return

    files.sort()
    
    logging.info(f"    {'FILENAME':<60} | {'SIZE':<10} | {'CLIENT':<25} | {'YEAR':<6}")
    logging.info("-" * 110)

    for f in files:
        full_path = os.path.join(DATA_DIR, f)
        size_bytes = os.path.getsize(full_path)
        
        # Parse info from standardized filename: {client}_{year}_{name}.xlsx
        try:
            # Regex to capture Client (Group 1) and Year (Group 2)
            # Assumes format: Client_Name_2024_FileName.xlsx
            match = re.match(r'^(.*)_(\d{4})_.+$', f)
            if match:
                client_inferred = match.group(1)
                year_inferred = match.group(2)
            else:
                client_inferred = "UNKNOWN"
                year_inferred = "????"
        except:
            client_inferred = "ERROR"
            year_inferred = "ERROR"
            
        logging.info(f"    {f[:57]+'...':<60} | {size_bytes:<10} | {client_inferred:<25} | {year_inferred:<6}")
        
        # Perform Detailed Diagnostic
        detectar_header_row(full_path)
        logging.info("-" * 110)

def clean_and_transform_file(file_path):
    """
    Applies individual file cleaning rules:
    1. Read header=3 (row 4).
    2. Normalize headers to find structural columns.
    3. Ffill descriptive columns so 'E' rows inherit from 'P'.
    4. Fill empty months with 0.
    5. Melt months into long format (Mes, Valor).
    6. Add 'client' and 'year' from filename.
    7. Save as *_clean.xlsx.
    """
    try:
        logging.info(f"    [CLEANING] {os.path.basename(file_path)}")
        
        # 1. Read Excel
        try:
            xls = pd.ExcelFile(file_path)
            sheet_names = [s.lower() for s in xls.sheet_names]
            
            target_sheets = ['resumen', 'plan anual de trabajo']
            actual_sheet_name = None
            for ts in target_sheets:
                if ts in sheet_names:
                    actual_sheet_name = xls.sheet_names[sheet_names.index(ts)]
                    break
            
            if not actual_sheet_name:
                logging.warning(f"      [SKIP] Target sheet not found in {file_path}. Available: {xls.sheet_names}")
                return False, f"Target sheet not found. Available: {xls.sheet_names}"
            
            # Read with header on row 4 (index 3 in pandas)
            df = pd.read_excel(file_path, sheet_name=actual_sheet_name, header=3)
            
        except Exception as e:
            logging.error(f"      [ERROR] Could not read sheet 'resumen' or header=3 for {file_path}: {e}")
            return False, f"Could not read sheet or header=3: {str(e)}"

        # 2. Normalize Headers to find required columns
        # Required structural columns (normalized mapping)
        expected_columns = {
            'ciclo': 'CICLO',
            'estandar': 'ESTÁNDAR',
            'responsable': 'RESPONSABLE',
            'objetivo_actividades_y_recursos': 'OBJETIVO, ACTIVIDADES Y RECURSOS',
            'cumplimiento_legal': 'CUMPLIMIENTO LEGAL',
            'status': 'STATUS',
            'enero': 'Enero', 'febrero': 'Febrero', 'marzo': 'Marzo',
            'abril': 'Abril', 'mayo': 'Mayo', 'junio': 'Junio',
            'julio': 'Julio', 'agosto': 'Agosto', 'septiembre': 'Septiembre',
            'octubre': 'Octubre', 'noviembre': 'Noviembre', 'diciembre': 'Diciembre'
        }
        
        col_mapping = {}
        for col in df.columns:
            # Clean column name
            norm_col = normalize_text(str(col)).lower()
            norm_col = re.sub(r'[^\w]', '_', norm_col)
            norm_col = re.sub(r'_+', '_', norm_col).strip('_')
            
            # Additional logic to catch variatons like "objetivo actividades y recursos"
            if 'objetivo' in norm_col and 'actividad' in norm_col:
                norm_col = 'objetivo_actividades_y_recursos'
            
            if norm_col in expected_columns:
                col_mapping[col] = expected_columns[norm_col]
        
        # Check if we have all necessary columns
        missing_cols = set(expected_columns.values()) - set(col_mapping.values())
        if missing_cols:
            logging.warning(f"      [WARNING] Missing structural columns: {missing_cols}. File might not be standard. Skipping.")
            return False, f"Missing columns: {missing_cols}"
            
        # Rename and filter columns
        df.rename(columns=col_mapping, inplace=True)
        df = df[list(expected_columns.values())]
        
        # 3. Ffill descriptive columns
        desc_cols = ['CICLO', 'ESTÁNDAR', 'RESPONSABLE', 'OBJETIVO, ACTIVIDADES Y RECURSOS', 'CUMPLIMIENTO LEGAL']
        df[desc_cols] = df[desc_cols].ffill()
        
        # 4. Filter Rows to only KEEP 'P' or 'E' statuses
        # The row MUST have a valid status. We clean the status first.
        df['STATUS'] = df['STATUS'].astype(str).str.strip().str.upper()
        # Remove asterisks if they imported as P* or E*
        df['STATUS'] = df['STATUS'].str.replace(r'[^PE]', '', regex=True)
        
        # Keep only rows where STATUS is exactly 'P' or 'E'
        df = df[df['STATUS'].isin(['P', 'E'])]
        
        if df.empty:
            logging.warning("      [WARNING] File became empty after filtering valid STATUS rows.")
            return False, "Empty after filtering valid STATUS rows"
            
        # 5. Fill NA in months with 0
        months = ['Enero', 'Febrero', 'Marzo', 'Abril', 'Mayo', 'Junio', 
                  'Julio', 'Agosto', 'Septiembre', 'Octubre', 'Noviembre', 'Diciembre']
        
        for month in months:
            # Convert to numeric, errors to NaN, then fill NaN with 0
            df[month] = pd.to_numeric(df[month], errors='coerce').fillna(0)
            
        # 6. Melt to Long Format
        melted_df = pd.melt(
            df, 
            id_vars=desc_cols + ['STATUS'],
            value_vars=months,
            var_name='Mes',
            value_name='Valor'
        )
        
        # 7. Add 'Cliente' and 'Año' Columns
        filename = os.path.basename(file_path)
        match = re.match(r'^(.*)_(\d{4})_.+$', filename)
        if match:
            client_val = match.group(1).replace('_', ' ').title()
            year_val = match.group(2)
        else:
            client_val = "Unknown"
            year_val = "Unknown"

        melted_df.insert(0, 'Año', year_val)
        melted_df.insert(1, 'Cliente', client_val)
        
        # 8. Save Clean Version
        clean_path = file_path.rsplit('.', 1)[0] + '_clean.xlsx'
        melted_df.to_excel(clean_path, index=False)
        logging.info(f"      [SUCCESS] Saved clean long-format file: {os.path.basename(clean_path)} (Shape: {melted_df.shape})")
        return True, "Success"

    except Exception as e:
        logging.error(f"      [ERROR] processing file {file_path}: {e}")
        return False, f"Error: {str(e)}"

def procesar_archivos_descargados(**kwargs):
    """
    Iterates over downloaded files and applies cleaning rules.
    """
    logging.info(">>> STEP 3.5: Clean and Transform Downloaded Files")
    
    if not os.path.exists(DATA_DIR):
        logging.warning("    No Data Directory found.")
        return

    files = [f for f in os.listdir(DATA_DIR) 
             if os.path.isfile(os.path.join(DATA_DIR, f)) 
             and f.endswith(('.xlsx', '.xls', '.xlsm'))
             and not f.endswith('_clean.xlsx')
             and not f.startswith('~')]
    
    results = []
    success_count = 0
    for f in files:
        full_path = os.path.join(DATA_DIR, f)
        success, reason = clean_and_transform_file(full_path)
        if success:
            success_count += 1
            status_emoji = "SUCCESS"
        else:
            status_emoji = "FAILED"
        results.append({"File": f, "Status": status_emoji, "Reason": reason})
            
    # Print Summary Report for Processing
    logging.info("=================================================================================")
    logging.info(">>> PROCESSING SUMMARY REPORT")
    logging.info("=================================================================================")
    logging.info(f"    {'FILENAME':<60} | {'STATUS':<10} | {'REASON'}")
    logging.info("-" * 115)
    for r in results:
        file_name = r['File'][:57] + '...' if len(r['File']) > 60 else r['File']
        reason = r['Reason'][:40] + '...' if len(r['Reason']) > 43 else r['Reason']
        logging.info(f"    {file_name:<60} | {r['Status']:<10} | {reason}")
    logging.info("=================================================================================")
    logging.info(f"    Processed {success_count}/{len(files)} files successfully.")

def consolidar_archivos(**kwargs):
    """
    Reads all *_clean.xlsx files, concatenates them,
    and saves the result to the 'consolidados' directory.
    """
    logging.info(">>> STEP 5: Consolidating Files")
    logging.info(f"    Source: {DATA_DIR}")
    logging.info(f"    Target: {CONSOLIDATED_DIR}")
    
    if not os.path.exists(DATA_DIR):
        logging.warning("    Source directory does not exist. Skipping consolidation.")
        return

    # List ONLY clean files
    all_files = [
        f for f in os.listdir(DATA_DIR)
        if os.path.isfile(os.path.join(DATA_DIR, f))
        and f.endswith('_clean.xlsx')
        and not f.startswith('~')
    ]
    
    if not all_files:
        logging.warning("    No '_clean.xlsx' files to consolidate.")
        return

    logging.info(f"    Found {len(all_files)} clean files to consolidate.")
    
    dfs = []
    
    # Expected structure after our new clean_and_transform_file
    expected_columns = [
        'Año', 'Cliente', 'CICLO', 'ESTÁNDAR', 'RESPONSABLE', 
        'OBJETIVO, ACTIVIDADES Y RECURSOS', 'CUMPLIMIENTO LEGAL', 
        'STATUS', 'Mes', 'Valor'
    ]
    
    results = []
    
    for filename in all_files:
        file_path = os.path.join(DATA_DIR, filename)
        try:
            # Read Clean Excel (Header is now row 0)
            df = pd.read_excel(file_path, header=0)
            
            # Validate structure
            missing_cols = set(expected_columns) - set(df.columns)
            if missing_cols:
                logging.warning(f"    [SKIP] {filename} is missing required columns: {missing_cols}")
                results.append({"File": filename, "Status": "SKIPPED", "Reason": f"Missing cols: {missing_cols}"})
                continue
                
            dfs.append(df[expected_columns]) # Ensure consistent column order
            logging.info(f"    [ADDED] {filename} (Shape: {df.shape})")
            results.append({"File": filename, "Status": "ADDED", "Reason": f"Shape: {df.shape}"})
        except Exception as e:
            logging.error(f"    [ERROR] Failed to read {filename}: {e}")
            results.append({"File": filename, "Status": "ERROR", "Reason": str(e)})
    
    # Print Summary Report for Consolidation
    logging.info("=================================================================================")
    logging.info(">>> CONSOLIDATION SUMMARY REPORT")
    logging.info("=================================================================================")
    logging.info(f"    {'FILENAME':<60} | {'STATUS':<10} | {'REASON'}")
    logging.info("-" * 115)
    for r in results:
        file_name = r['File'][:57] + '...' if len(r['File']) > 60 else r['File']
        reason = r['Reason'][:40] + '...' if len(r['Reason']) > 43 else r['Reason']
        logging.info(f"    {file_name:<60} | {r['Status']:<10} | {reason}")
    logging.info("=================================================================================")

    if not dfs:
        logging.warning("    No valid dataframes to concatenate.")
        return
        
    try:
        logging.info("    Concatenating dataframes...")
        consolidated_df = pd.concat(dfs, ignore_index=True)
        
        # Generate Output Filename with Timestamp
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        output_filename = f"plan_anual_trabajo_consolidado_{timestamp}.xlsx"
        output_path = os.path.join(CONSOLIDATED_DIR, output_filename)
        
        # Save Consolidated File
        logging.info(f"    Saving consolidated file to: {output_path}")
        consolidated_df.to_excel(output_path, index=False)
        
        logging.info("    [SUCCESS] Consolidation complete.")
        logging.info(f"    Total Rows: {len(consolidated_df)}")
        logging.info(f"    Total Columns: {len(consolidated_df.columns)}")
        
    except Exception as e:
        logging.error(f"    [ERROR] Consolidation failed: {e}")
        raise e

with DAG(
    'automatizacion_plan_anual_de_trabajo',
    default_args=default_args,
    description='Google Drive Discovery -> Download Local -> Inspect -> Consolidate',
    schedule_interval=None,
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['gdrive', 'automation', 'plan', 'etl_v2'],
) as dag:

    start_task = PythonOperator(
        task_id='start_pipeline',
        python_callable=log_start,
    )

    check_access_task = PythonOperator(
        task_id='verificar_credenciales_y_acceso',
        python_callable=check_drive_access,
    )

    list_and_download_task = PythonOperator(
        task_id='download_files_local',
        python_callable=list_and_download_drive_files,
    )

    inspect_task = PythonOperator(
        task_id='listar_archivos_descargados',
        python_callable=listar_archivos_descargados,
    )

    process_task = PythonOperator(
        task_id='procesar_archivos_descargados',
        python_callable=procesar_archivos_descargados,
    )

    consolidate_task = PythonOperator(
        task_id='consolidar_archivos',
        python_callable=consolidar_archivos,
    )

    end_task = PythonOperator(
        task_id='end_pipeline',
        python_callable=log_end,
    )

    # Updated Sequence
    # check -> download -> process (clean) -> inspect (raw) -> consolidate (clean)
    start_task >> check_access_task >> list_and_download_task >> process_task >> inspect_task >> consolidate_task >> end_task
