import pandas as pd
from google.cloud.exceptions import NotFound
from google.cloud import bigquery
from google.oauth2 import service_account
import os
from datetime import datetime, timedelta
import time
import io
import hashlib
import requests
session = requests.Session()

def day_iter(start_date, end_date):
    """Iterator to generate dates day by day between start_date and end_date"""
    current_date = start_date
    delta = timedelta(days=1)
    
    while current_date <= end_date:
        yield current_date
        current_date += delta

def rename_dataframe(imported_df,new_column_names):
	renamed_df = imported_df.rename(columns=new_column_names)
	return renamed_df

def transformaion_mapping(imported_df, imported_df_join_column_name, transformaion_df, transformaion_df_column_to_be_get) :
    transformaion_df_join_column_name = transformaion_df.columns[0]
    transformaion_df = transformaion_df[[transformaion_df_join_column_name,transformaion_df_column_to_be_get]].copy(deep=True)
    transformed_df = pd.merge(imported_df,transformaion_df,how="left",left_on=imported_df_join_column_name,right_on=transformaion_df_join_column_name)
    transformed_df.columns = [col.strip() for col in transformed_df.columns]
    if imported_df_join_column_name != transformaion_df_join_column_name:
        transformed_df.drop(columns=transformaion_df_join_column_name,inplace=True)
    return transformed_df

def data_preprocess(df):
    try:
        col_lst = df.columns.tolist()
        df.columns = col_lst

        column_to_list = df.columns.tolist()
        column_to_list = [col_name.replace(',', '_').replace(' ', '_').replace('$', '_').replace('(', '_').replace(')', '_').replace('.','_').replace('%', '_').replace('/', '_').replace('-', '_').replace('*', '_').replace('?', '_').replace(':', '_').replace('#', '_') for col_name in column_to_list]
        df.columns = column_to_list

        status_text = "Data has been pre-processed successfully"
        print("[data_preprcess] response-pre_process was successful")
        return df, status_text

    except Exception as e:
        status_text=str(e)
        print(status_text)
        return None,status_text
    
class TableManager:
    def __init__(self, projectid, client, credentials=None):
        self.projectid = projectid
        self.client = client
        self.credentials = credentials

    def create_regular_table(self,tablename,generated_schema):
        table=self.projectid+"."+ ".".join(tablename.split(".")[1:])
        try: 
            self.client.get_table(table)  # Make an API request.   
        except NotFound:
            schema=[]
            for dic in generated_schema:
                schema.append(bigquery.SchemaField(dic['name'], dic['type']))
            table = bigquery.Table(table, schema=schema)
            table = self.client.create_table(table)  # Make an API request.
            print(
                "Created table {}.{}.{}".format(table.project, table.dataset_id, table.table_id)
            )  

class BigQueryManager:
    def __init__(self, bq_cred):
        """
        Initializes the BigQueryManager with credentials and media file path.
        """
        self.bq_cred = bq_cred
        self.credentials = service_account.Credentials.from_service_account_file(
            self.bq_cred, scopes=["https://www.googleapis.com/auth/cloud-platform"]
        )
        self.client = bigquery.Client(credentials=self.credentials, project=self.credentials.project_id)
        self.projectid = self.credentials.project_id

    # Used only for index_cal ssp to push entire data
    def appending_data_to_bq_without_dedup(self, df, tablename):
        """
        Append data to BigQuery without any deduplication logic.
        This will append ALL rows regardless of duplicates.
        """
        try:
            os.environ['GOOGLE_APPLICATION_CREDENTIALS'] = self.bq_cred
            
            credentials = service_account.Credentials.from_service_account_file(
                self.bq_cred, 
                scopes=["https://www.googleapis.com/auth/cloud-platform"]
            )
            print(f"[appending_without_dedup] Credentials loaded")
            
            big_query_client = bigquery.Client(
                credentials=credentials, 
                project=credentials.project_id
            )
            print(f"[appending_without_dedup] BigQuery client created")
            
            projectid = credentials.project_id
            table = projectid + "." + ".".join(tablename.split(".")[1:])
            print(f"[appending_without_dedup] Target table: {table}")
            
            # Get existing table schema
            try:
                tablee = big_query_client.get_table(".".join(tablename.split(".")[1:]))
                print(f"[appending_without_dedup] Table found, mapping columns")
                
                # Map DataFrame columns to match BQ schema
                df.columns = [i.name for i in tablee.schema]
                print(f"[appending_without_dedup] Columns mapped: {df.columns.tolist()}")
                
            except NotFound: 
                print(f"[appending_without_dedup] Table not found, will create new table")
                # Table will be created automatically by to_gbq
            
            # Direct append without any deletion
            print(f"[appending_without_dedup] Starting data push, rows={len(df)}")
            
            df.to_gbq(
                ".".join(tablename.split(".")[1:]), 
                project_id=projectid, 
                if_exists='append',  # Pure append
                credentials=credentials,
                progress_bar=False
            )
            
            print(f"[appending_without_dedup] Data pushed successfully at {datetime.now()}")
            
            # Get row count
            time.sleep(5)  # Reduced from 10 to 5 seconds
            row_query = f"SELECT COUNT(*) as count FROM `{table}`"
            query_job = big_query_client.query(row_query)
            row_result = query_job.result()
            row_count = next(row_result)['count']
            
            print(f"[appending_without_dedup] Total rows in table: {row_count}")
            
            big_query_client.close()
            
            status_text = "File has been pushed successfully"
            
            return status_text, row_count, row_count
            
        except Exception as e:
            status_text = str(e)
            print(f"[appending_without_dedup] Error: {status_text}")
            return status_text, 0, 0
        
def get_max_date_created_from_bq(table_name: str, credential: str) -> tuple:
    """
    Query BigQuery to get the maximum dateCreated value from the specified table.
    
    Args:
        table_name: Full table name in format "project.dataset.table"
        credential: Path to service account JSON file
    
    Returns:
        Tuple of (max_date_created, column_exists)
        - max_date_created: datetime object of max dateCreated, or None
        - column_exists: True if dateCreated column exists, False otherwise
    """
    try:
        credentials = service_account.Credentials.from_service_account_file(
            credential, 
            scopes=["https://www.googleapis.com/auth/cloud-platform"]
        )
        client = bigquery.Client(credentials=credentials, project=credentials.project_id)
        
        # First check if table exists and if dateCreated column exists
        try:
            table = client.get_table(table_name)
            column_names = [field.name for field in table.schema]
            
            if 'dateCreated' not in column_names:
                print(f"[get_max_date_created] dateCreated column does not exist in {table_name}")
                print("[get_max_date_created] Will use old logic (latest 2 files)")
                client.close()
                return None, False
                
        except NotFound:
            print(f"[get_max_date_created] Table {table_name} not found")
            print("[get_max_date_created] Will use old logic (latest 2 files)")
            client.close()
            return None, False
        
        # Construct the query
        query = f"""
        SELECT MAX(dateCreated) as max_date_created
        FROM `{table_name}`
        """
        
        print(f"[get_max_date_created] Querying max dateCreated from {table_name}")
        
        query_job = client.query(query)
        result = query_job.result()
        
        row = next(result, None)
        
        if row and row['max_date_created']:
            max_date = row['max_date_created']
            print(f"[get_max_date_created] Found max dateCreated: {max_date}")
            client.close()
            return max_date, True
        else:
            print("[get_max_date_created] Table is empty or no dateCreated values")
            print("[get_max_date_created] Will use old logic (latest 2 files)")
            client.close()
            return None, False
            
    except Exception as e:
        print(f"[get_max_date_created] Error querying BigQuery: {str(e)}")
        print("[get_max_date_created] Will use old logic (latest 2 files)")
        if 'client' in locals():
            client.close()
        return None, False
    
def download_with_md5(url, headers, expected_md5, hour):
    for attempt in range(1, 4):
        try:
            print(f"[Index CAL] Download attempt {attempt} for hour {hour}")

            res = session.get(
                url,
                headers=headers,
                stream=True,
                timeout=(10, 300)  # 10s connect, 5 min read
            )
            res.raise_for_status()

            buffer = io.BytesIO()
            md5 = hashlib.md5()

            for chunk in res.iter_content(chunk_size=1024 * 1024):
                if chunk:
                    md5.update(chunk)
                    buffer.write(chunk)

            buffer.seek(0)

            if md5.hexdigest() != expected_md5:
                raise ValueError("MD5 checksum mismatch")

            print(f"[Index CAL] Download complete & verified for hour {hour}")
            return buffer

        except Exception as e:
            print(f"[Index CAL] Download failed (attempt {attempt}): {e}")
            if attempt == 3:
                raise