import os
import logging
import pytz
import json
from datetime import datetime
from fastapi import FastAPI, Request, HTTPException
from google.cloud import storage, bigquery

# ---------------------------------------------------------
# Environment Variables
# ---------------------------------------------------------
TARGET_FILENAME = os.getenv("TARGET_FILENAME")      
PROCESSED_BUCKET = os.getenv("PROCESSED_BUCKET")    
BQ_PROJECT_ID = os.getenv("BQ_PROJECT_ID")
BQ_DATASET = os.getenv("BQ_DATASET")
BQ_TABLE = os.getenv("BQ_TABLE")
TIMEZONE = "America/Los_Angeles"

# ---------------------------------------------------------
# Logging & Clients
# ---------------------------------------------------------
logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)

app = FastAPI()
storage_client = storage.Client()
bq_client = bigquery.Client(project=BQ_PROJECT_ID)

# ---------------------------------------------------------
# BigQuery Logic (Load Only — No Snapshot)
# ---------------------------------------------------------
def run_bq_pipeline(source_uri: str):
    table_id = f"{BQ_PROJECT_ID}.{BQ_DATASET}.{BQ_TABLE}"

    logger.info(f"STEP: Starting BigQuery Load Job (WRITE_TRUNCATE) from {source_uri}")
    job_config = bigquery.LoadJobConfig(
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        source_format=bigquery.SourceFormat.CSV,
        skip_leading_rows=1,
        autodetect=True
    )
    
    load_job = bq_client.load_table_from_uri(source_uri, table_id, job_config=job_config)
    load_job.result()
    
    table = bq_client.get_table(table_id)
    logger.info(f"SUCCESS: BigQuery load complete. Total rows: {table.num_rows}")
    return table.num_rows

# ---------------------------------------------------------
# Main Handler
# ---------------------------------------------------------
@app.post("/cloud-bucket-updated")
async def cloud_bucket_updated(request: Request):
    file_name = None
    bucket_name = None
    la_tz = pytz.timezone(TIMEZONE)
    
    try:
        body = await request.body()
        payload = json.loads(body.decode('utf-8'))
        if isinstance(payload, str):
            payload = json.loads(payload)
            
        file_name = payload.get("name")
        bucket_name = payload.get("bucket")

        if not file_name or file_name != TARGET_FILENAME:
            logger.info(f"IGNORED: Event for file '{file_name}' does not match TARGET_FILENAME")
            return {"status": "ignored"}

        logger.info(f"START: Processing pipeline for file: {file_name}")
        base_name = os.path.basename(file_name)
        
        src_bucket = storage_client.bucket(bucket_name)
        dest_bucket = storage_client.bucket(PROCESSED_BUCKET)
        
        # Step 2: GCS Copy (Keep Source File)
        logger.info(
            f"STEP: Copying {file_name} from {bucket_name} to {PROCESSED_BUCKET}. "
            "Source file is NOT deleted."
        )
        source_blob = src_bucket.blob(file_name)
        under_process_blob = dest_bucket.blob(f"under_process/{base_name}")
        under_process_blob.rewrite(source_blob)
        
        # Step 3: BigQuery Load
        gcs_uri = f"gs://{PROCESSED_BUCKET}/under_process/{base_name}"
        rows = run_bq_pipeline(gcs_uri)

        # Step 4: GCS Success Archive
        prefix = datetime.now(la_tz).strftime("%Y%m%d_%H%M%S_")
        success_path = f"successfully_processed_files/{prefix}{base_name}"
        dest_bucket.rename_blob(under_process_blob, success_path)
        
        logger.info(f"FINISHED: Pipeline complete. Original kept in {bucket_name}")
        return {"status": "success", "rows": rows}

    except Exception as exc:
        logger.error(f"PIPELINE_ERROR: {str(exc)}")
        try:
            if file_name:
                prefix = datetime.now(la_tz).strftime("%Y%m%d_%H%M%S_")
                failed_name = f"failed_files/{prefix}{os.path.basename(file_name)}"
                p_bucket = storage_client.bucket(PROCESSED_BUCKET)
                up_blob = p_bucket.blob(f"under_process/{os.path.basename(file_name)}")
                if up_blob.exists():
                    p_bucket.rename_blob(up_blob, failed_name)
        except Exception as move_err:
            logger.error(f"CRITICAL: Failed recovery: {move_err}")
        raise HTTPException(status_code=500, detail=str(exc))

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8080)
