from utils import rename_dataframe, transformaion_mapping, data_preprocess, TableManager, BigQueryManager
import pandas as pd
from google.oauth2 import service_account
from google.cloud import bigquery

ovl_col = "timestamp"
table_name = "project_id.dataset.tablename"
table_type = "Regular"

dimensions = {
    "auction_id": "auction_id",
    "timestamp": "timestamp",
    "country": "country",
    "state": "state",
    "dma": "dma",
    "zip_postal": "zip_postal",
    "device_type": "device_type",
    "operating_system": "operating_system",
    "browser": "browser",
    "partner_id": "partner_id",
    "site_id": "site_id",
    "creative_type": "creative_type",
    "domain": "domain",
    "app_bundle": "app_bundle",
    "inventory_channel": "inventory_channel",
    "supply_source": "supply_source",
    "slot_id": "slot_id",
    "size": "size",
    "event_type": "event_type",
    "event_opportunity": "event_opportunity",
    "gross_revenue": "gross_revenue",
    "net_revenue": "net_revenue",
    "dsp_id": "dsp_id",
    "trading_desk_id": "trading_desk_id",
    "campaign_id": "campaign_id",
    "campaign_name": "campaign_name",
    "brand_id": "brand_id",
    "brand_name": "brand_name",
    "creative_id": "creative_id",
    "creative_name": "creative_name",
    "deal_id": "deal_id",
    "internal_deal_id": "internal_deal_id",
    "cookie_match_status": "cookie_match_status",
    "a_domain": "a_domain",
    "pub_rev_share": "pub_rev_share",
    "billing_term_id": "billing_term_id",
    "p_ids": "p_ids",
    "discount_amount": "discount_amount",
    "video_placement_type": "video_placement_type",
    "viewability_scores": "viewability_scores",
    "marketplace_owner_id": "marketplace_owner_id",
    "media_spend": "media_spend",
    "marketplace_media_spend": "marketplace_media_spend",
    "marketplace_owner_fee": "marketplace_owner_fee",
    "marketplace_index_fee": "marketplace_index_fee",
    "min_ad_duration": "min_ad_duration",
    "max_ad_duration": "max_ad_duration",
    "content_rating": "content_rating",
    "content_livestream": "content_livestream",
    "content_language": "content_language",
    "content_network": "content_network",
    "content_channel": "content_channel",
    "content_genre": "content_genre",
    "marketplace_total_fee": "marketplace_total_fee",
    "marketplace_publisher_spend": "marketplace_publisher_spend"
}

metrics = {
    
}

use_mapping = False
mappings = [
    {"column_to_be_mapped":"", "mapping_file":"./mapping_file.xlsx", "column_to_be_used":""},    
]
credential="./service_account.json"

def bq_push(df):
    renamed_column={}
    if metrics:
        renamed_column.update(metrics)
        print("[write_to_bq] Metrics renamed successfully")
    if dimensions:
        renamed_column.update(dimensions)    
        print("[write_to_bq] Dimensions renamed successfully")
    import_df = rename_dataframe(df,renamed_column)
    print("[write_to_bq] columns after renaming are:{}".format(import_df.columns))
    print("[write_to_bq] Dataframe columns have been renamed successfully proceeding to D&M filtering")

    final_columns = list(renamed_column.values())

    # Add dateCreated to final columns if it exists in the dataframe
    if 'dateCreated' in import_df.columns and 'dateCreated' not in final_columns:
        final_columns.append('dateCreated')
        print("[write_to_bq] Added dateCreated to final columns")

    df = import_df[final_columns]
    print("[write_to_bq] DF after D&M filtering is:{}".format(df.columns))

    if use_mapping:
        for map in mappings:
            df = transformaion_mapping(df,map.column_to_be_mapped,pd.read_excel(map.mapping_file),map.column_to_be_used)
    print("[write_to_bq] Mapping complete, proceeding to datapreprocess")
    print("[write_to_bq] columns after mapping are:{}".format(df.columns))
    
    df, message = data_preprocess(df)
    print("[write_to_bq] response-After data preprocess updated df is:{}".format(df))
    type_mapping = {
                    'i': 'INTEGER',
                    'b': 'BOOLEAN',
                    'f': 'FLOAT',
                    'O': 'STRING',
                    'S': 'STRING',
                    'U': 'STRING',
                    'M': 'TIMESTAMP'
    }

    credentials = service_account.Credentials.from_service_account_file(credential, scopes=["https://www.googleapis.com/auth/cloud-platform"],)

    client = bigquery.Client(credentials=credentials, project=credentials.project_id,)

    projectid=credentials.project_id
    fields=[]

    
    print("[write_to_bq] response-In Append else block columns are {}",df.columns)

    df[ovl_col] = pd.to_datetime(df[ovl_col], errors="coerce")
    df["dateCreated"] = pd.to_datetime(
        df["dateCreated"],
        errors="coerce",
        utc=True
    )
    print(df["dateCreated"].dtype)

    for column_name, dtype in df.dtypes.items(): 
        if column_name==ovl_col or column_name == "dateCreated":
            fields.append({'name': column_name,'type': 'TIMESTAMP'})
        else:
            fields.append({'name': column_name,'type': type_mapping.get(dtype.kind, 'STRING')})
    TableManager(projectid, client).create_regular_table(table_name, fields)

    message, val_count, size = BigQueryManager(credential).appending_data_to_bq_without_dedup(df, table_name)
    print("[write_to_bq] response-Big Query execution finished!")
    print("[write_to_bq] response-File removed!")
    return message, val_count, size