from datetime import datetime, timedelta
import logging
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.google.common.hooks.base_google import GoogleBaseHook
from googleapiclient.discovery import build

# Define default arguments
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,                    # Try twice
    'retry_delay': timedelta(seconds=30), # Wait 30s between retries (fail faster for debugging)
}

def log_start(**kwargs):
    logging.info(">>> STARTING DAG: list_gdrive_folders_dag")

def log_end(**kwargs):
    logging.info(">>> FINISHED DAG: list_gdrive_folders_dag")

def list_drive_files(**kwargs):
    """
    Connects to Google Drive using GoogleBaseHook to force scopes, 
    then lists files/folders accessible to the service account.
    """
    try:
        logging.info("=================================================================================")
        logging.info(">>> STEP 1: Starting Google Drive File List Task")
        logging.info("=================================================================================")

        # 1. Credentials with Scopes
        logging.info(">>> STEP 2: Getting Credentials (default)...")
        try:
            # Initialize Hook without scopes first
            hook = GoogleBaseHook(gcp_conn_id='google_cloud_default')
            creds = hook.get_credentials() 
            
            # Manually add the Drive scope
            target_scopes = ['https://www.googleapis.com/auth/drive']
            
            if hasattr(creds, 'with_scopes'):
                logging.info("    [INFO] Applying explicit Drive scopes to credentials...")
                creds = creds.with_scopes(target_scopes)
            else:
                logging.warning("    [WARNING] Credentials object does not support .with_scopes(). Using as is.")

            logging.info("    [SUCCESS] Credentials prepared.")
            
            if hasattr(creds, 'service_account_email'):
                 logging.info(f"    [DEBUG] Service Account Email: {creds.service_account_email}")
            else:
                 logging.info(f"    [DEBUG] Credential Type: {type(creds)}")
        except Exception as e:
            logging.error(f"    [FAILURE] Failed to get credentials: {e}")
            raise e

        # 2. Build Service
        logging.info(">>> STEP 3: Building Google Drive Service (v3)...")
        try:
            service = build('drive', 'v3', credentials=creds, cache_discovery=False)
            logging.info("    [SUCCESS] Service built successfully.")
        except Exception as e:
            logging.error(f"    [FAILURE] Failed to build service: {e}")
            raise e

        # 3. Execute Query
        logging.info(">>> STEP 4: Executing API Query to list files...")
        query = "trashed = false"
        logging.info(f"    Query used: {query}")
        
        try:
            # We need to fetch 'parents' to build the path
            files = service.files().list(
                q=query,
                fields="nextPageToken, files(id, name, mimeType, parents, owners)",
                pageSize=1000  # Increased page size to get more structure
            ).execute()
            logging.info("    [SUCCESS] API Query returned a response.")
        except Exception as e:
            logging.error(f"    [FAILURE] API Query failed. Permissions/Enabled API? Error: {e}")
            raise e

        items = files.get('files', [])

        if not items:
            logging.info(">>> STEP 5: Processing Results - No files found.")
            logging.info("==================================================================================")
            return

        logging.info(f">>> STEP 5: Processing Results - Found {len(items)} items. Building paths...")
        logging.info("---------------------------------------------------------------------------------")
        
        # --- PATH RESOLUTION LOGIC ---
        # 1. Build a map of ID -> Name and ID -> ParentID for quick lookup
        file_map = {item['id']: item for item in items}
        
        def get_full_path(file_id, current_path=[]):
            """Recursively builds the path for a given file_id."""
            if file_id not in file_map:
                # If parent is not in our list (maybe root or shared folder not scraped), stop here
                return "/" + "/".join(reversed(current_path))
            
            file_obj = file_map[file_id]
            current_path.append(file_obj['name'])
            
            parents = file_obj.get('parents', [])
            if not parents:
                # No parents means it's likely in the root directory
                return "/" + "/".join(reversed(current_path))
            
            # Google Drive files can have multiple parents, we'll just take the first one for the path
            return get_full_path(parents[0], current_path)

        for item in items:
            name = item.get('name')
            file_id = item.get('id')
            mime_type = item.get('mimeType')
            owners = item.get('owners', [])
            owner_emails = [o.get('emailAddress') for o in owners]
            
            # Calculate full path
            full_path = get_full_path(file_id, [])

            # Log details clearly
            logging.info(f"FILE: {full_path}")
            logging.info(f"  - Name: {name}")
            logging.info(f"  - ID: {file_id}")
            logging.info(f"  - Type: {mime_type}")
            logging.info(f"  - Owners: {owner_emails}")
            
            if 'nextaicontacto@gmail.com' in owner_emails:
                logging.info(f"  *** TARGET MATCH: belongs to nextaicontacto@gmail.com ***")
            
            logging.info("---------------------------------------------------------------------------------")

        logging.info("=================================================================================")
        logging.info(">>> COMPLETED: Listing finished successfully.")
        logging.info("=================================================================================")

    except Exception as e:
        logging.error("!!! CRITICAL ERROR: An unexpected error occurred.")
        logging.error(e)
        raise e

with DAG(
    'list_gdrive_folders_dag',
    default_args=default_args,
    description='A DAG to list Google Drive folders and files',
    schedule_interval=None,
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['gdrive', 'google'],
) as dag:

    start_task = PythonOperator(
        task_id='start_pipeline',
        python_callable=log_start,
    )

    list_files_task = PythonOperator(
        task_id='list_gdrive_files',
        python_callable=list_drive_files,
    )

    end_task = PythonOperator(
        task_id='end_pipeline',
        python_callable=log_end,
    )

    start_task >> list_files_task >> end_task
