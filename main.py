from typing import Dict
import pandas as pd
import requests
import gzip
import traceback
from datetime import datetime
from ingestion import bq_push
from utils import get_max_date_created_from_bq, download_with_md5, get_bq_shard_table
import os
from dotenv import load_dotenv

load_dotenv()

def fetch_index_cal(
    credentials: Dict[str, str], 
    table_name: str, 
    credential: str,
    call_count: int = 1
) -> tuple:
    """
    Fetch Index Exchange CAL data using Index Exchange API with incremental loading.

    Args:
        credentials: Dictionary containing Index Exchange API credentials (secret_key)
        table_name: BigQuery table name to check for existing data
        credential: Path to service account JSON file
        call_count: Which file to process (1 for first new file, 2 for second, etc.)

    Returns:
        Tuple of (chunk_generator, status_message, file_metadata)
    """

    print("[Index CAL Reporting] Inside fetch_index_cal")

    try:
        index_creds = credentials
        print("[Index CAL Reporting] Credentials loaded successfully")
    except KeyError:
        print("[Index CAL Reporting] Missing Index Exchange credentials")
        return None, "Missing Index Exchange credentials", None

    # Extract credentials
    secret_key = index_creds.get("secret_key")

    # Validate credentials
    if not secret_key:
        print("[Index CAL Reporting] Missing required credential: secret_key")
        return None, "Missing required credential: secret_key. Please check your credentials!", None

    try:
        # Step 1: AUTHENTICATE - Get OAuth token
        print("[Index CAL Reporting] Authenticating...")
        headers = {'Authorization': 'Basic ' + secret_key}
        auth_url = 'https://identity.indexexchange.com/auth/realms/eventlog/protocol/openid-connect/token'
        
        auth_res = requests.post(auth_url, headers=headers, data={'grant_type': 'client_credentials'})
        print(f"[Index CAL Reporting] Auth status code: {auth_res.status_code}")
        
        if auth_res.status_code == 401:
            error_data = auth_res.json()
            error_description = error_data.get("error_description", "Authentication failed")
            print(f"[Index CAL Reporting] Auth failed: {error_description}")
            return None, error_description, None
        
        access_token = auth_res.json()["access_token"]
        print("[Index CAL Reporting] Authentication successful")

        # Step 2: GET AVAILABLE DOWNLOADS
        print("[Index CAL Reporting] Fetching available downloads...")
        token_header = {'Authorization': 'Bearer ' + access_token}
        downloads_url = 'https://app.indexexchange.com/api/cal/v1/downloads'
        
        downloads_res = requests.get(downloads_url, headers=token_header)
        print('this is the status code', downloads_res.status_code)

        if not downloads_res.status_code == 200:
            print("[Index CAL Reporting] Failed to fetch available downloads")
            return None, "Failed to fetch available downloads from Index Exchange.", None
        
        downloads = downloads_res.json()
        
        print('these are the downloads', downloads)
        print(f"[Index CAL Reporting] Number of available downloads: {downloads.get('count', 0)}")

        if not downloads.get('availableDownloads'):
            print("[Index CAL Reporting] No downloads available")
            return None, "No data available for download.", None

        # Step 3: GET MAX dateCreated FROM BIGQUERY
        max_date_created_bq, max_ts_hour_bq = get_max_date_created_from_bq(table_name, credential)

        # Step 4: FILTER FILES BASED ON dateCreated AND STATUS
        print("[Index CAL Reporting] Filtering files...")
        
        # Filter files with status 'downloaded' and sort by hour (most recent first)
        downloaded_files = [
            download for download in downloads['availableDownloads'] 
            if download['downloadStatus'] == 'downloaded'
        ]
        
        if not downloaded_files:
            print("[Index CAL Reporting] No files with 'downloaded' status found")
            return None, "No files with 'downloaded' status available.", None
        
        # Decide filtering strategy based on whether dateCreated column exists
        if max_date_created_bq and max_ts_hour_bq:
            # NEW LOGIC: Incremental loading based on dateCreated
            print(f"[Index CAL Reporting] Using incremental logic - filtering files with dateCreated > {max_date_created_bq}")
            new_files = []
            for download in downloaded_files:
                file_date_created = datetime.fromisoformat(download['dateCreated'].replace('Z', '+00:00'))
                file_hour = datetime.fromisoformat(download["hour"].replace("Z", "+00:00"))  # already HH:00
                if (
                    file_date_created > max_date_created_bq
                    or (
                        file_date_created == max_date_created_bq
                        and file_hour > max_ts_hour_bq
                    )
                ):
                    new_files.append(download)
            
            downloaded_files = new_files
            print(f"[Index CAL Reporting] Found {len(downloaded_files)} new files after incremental filtering")
            
            if not downloaded_files:
                print("[Index CAL Reporting] No new files to process")
                return None, "No new files to process. All files already ingested.", None
            
            # Sort by dateCreated (oldest first for incremental loading)
            downloaded_files.sort(key=lambda x: x['dateCreated'])
        else:
            # OLD LOGIC: Take latest 2 files with 'downloaded' status
            print("[Index CAL Reporting] Using old logic - taking latest 2 files with 'downloaded' status")
            print(f"[Index CAL Reporting] Reason: {'Table/column does not exist' if not (max_date_created_bq and max_ts_hour_bq) else 'No existing data in table'}")
            
            # Sort by hour in descending order (most recent first)
            downloaded_files.sort(key=lambda x: x['hour'], reverse=True)
            
            # Take only the latest 2 files
            downloaded_files = downloaded_files[:2]
            print(f"[Index CAL Reporting] Selected {len(downloaded_files)} files using old logic")
            
            # For old logic, reverse the list so we process oldest of the 2 files first
            downloaded_files.reverse()

        # Select exactly ONE file per call
        selected_file = downloaded_files[0]
        download = selected_file

        download_url = download['downloadURL']
        md5sum_expected = download['md5sum']
        hour = download.get('hour', 'unknown')
        date_created = download.get('dateCreated')

        shard_table = get_bq_shard_table(table_name, hour)

        print(f"[Index CAL] Shard table resolved: {shard_table}")
                
        print(f"[Index CAL Reporting] Processing file: hour={hour}, dateCreated={date_created}")

        # Step 5: DOWNLOAD FILE
        buffer = download_with_md5(
            url=download_url,
            headers=token_header,
            expected_md5=md5sum_expected,
            hour=hour
        )

        print(f"[Index CAL Reporting] MD5 checksum verified for hour {hour}")
        
        # Decompress gzip and read as CSV
        try:
            buffer.seek(0)

            def chunk_generator(buf, date_created_value):
                try:
                    with gzip.open(buf, "rt") as f:
                        total = 0

                        for i, chunk in enumerate(
                                pd.read_csv(f, chunksize=50000, engine="c", low_memory=False),
                                start=1
                            ):
                            
                            # Add dateCreated column to each chunk
                            chunk['dateCreated'] = date_created_value

                            print(
                                f"[Index CAL] Generator yielding chunk {i}, rows={len(chunk)}"
                            )
                            total += len(chunk)
                            yield chunk
                        print(
                            f"[Index CAL] Generator completed. Total rows for hour {hour}: {total}"
                        )
                except Exception as e:
                    print(f"[Index CAL] Error in chunk generator: {str(e)}")
                    raise
                finally:
                    # Clean up the buffer after iteration completes
                    buf.close()
        except Exception as e:
            print(f"[Index CAL Reporting] Failed to read CSV for hour {hour}: {str(e)}")
            return None, f"Failed to read CSV for hour {hour}", None

        # Return chunk generator with file metadata
        file_metadata = {
            'hour': hour,
            'dateCreated': date_created,
            'fileSize': download.get('fileSize'),
            'total_new_files': len(downloaded_files),
            'shard_table': shard_table
        }

        return chunk_generator(buffer, date_created), "success", file_metadata

    except requests.exceptions.RequestException as e:
        print(f"[Index CAL Reporting] API request error: {str(e)}")
        print(f"[Index CAL Reporting] Traceback: {traceback.format_exc()}")
        return None, f"API request error: {str(e)}", None
    
    except Exception as e:
        print(f"[Index CAL Reporting] Unexpected error: {str(e)}")
        print(f"[Index CAL Reporting] Traceback: {traceback.format_exc()}")
        return None, f"Unexpected error: {str(e)}", None
    
# ============================================================================
# MAIN PROCESSING FUNCTION WITH BQ_PUSH INTEGRATION
# ============================================================================

def process_index_cal_to_bq(
    credentials: Dict[str, str], 
    table_name: str, 
    credential: str,
) -> tuple:
    """
    Process Index CAL files and push to BigQuery using bq_push.
    Handles both calls (call_count=1 and call_count=2) automatically.
    
    Args:
        credentials: Index Exchange API credentials
        table_name: BigQuery table name
        credential: Path to service account JSON
    
    Returns:
        Tuple of (total_rows_pushed, total_files_processed, status_message)
    """
    
    total_rows_pushed = 0
    files_processed = 0
    
    call_count = 1
    while True:
        print(f"\n{'='*80}")
        print(f"[process_index_cal_to_bq] Processing call_count={call_count}")
        print(f"{'='*80}\n")
        
        chunk_gen, status, metadata = fetch_index_cal(
            credentials=credentials,
            table_name=table_name,
            credential=credential,
            call_count=call_count
        )
        
        if not chunk_gen or status != "success":
            print(f"[process_index_cal_to_bq] Call {call_count} - {status}")
            break   # 🔴 THIS IS CRITICAL

        print(f"[process_index_cal_to_bq] Call {call_count} - Processing file: {metadata}")
        
        # Process each chunk and push to BQ
        chunk_number = 0
        file_rows_pushed = 0
        
        try:
            for chunk in chunk_gen:
                chunk_number += 1
                message, val_count, size = bq_push(df=chunk, table_name=metadata["shard_table"])
                file_rows_pushed += val_count
                
        except Exception as e:
            print(f"[process_index_cal_to_bq] Error processing call {call_count}: {e}")
            break   # optional but safer
                
        total_rows_pushed += file_rows_pushed
        files_processed += 1
        call_count += 1  

    print(f"\n{'='*80}")
    print(f"[process_index_cal_to_bq] ALL PROCESSING COMPLETE")
    print(f"[process_index_cal_to_bq] Total files processed: {files_processed}")
    print(f"[process_index_cal_to_bq] Total rows pushed: {total_rows_pushed}")
    print(f"{'='*80}\n")
    
    return total_rows_pushed, files_processed, "Processing completed successfully"

if __name__ == "__main__":

    credentials = {"secret_key": os.getenv("secret_key")}
    table_name = "project_id.dataset.tablename"
    credential = "./service_account.json"

    rows_pushed, files_processed, message = process_index_cal_to_bq(
        credentials=credentials,
        table_name=table_name,
        credential=credential,
    )

    if "success" in message:
        print(f"Successfully processed {files_processed} file(s), total rows pushed: {rows_pushed}")
    else:
        print(f"Error: {message}")