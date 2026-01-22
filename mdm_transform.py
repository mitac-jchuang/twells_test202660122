import logging

import pandas as pd
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from google.cloud import bigquery
from pydantic import BaseModel, Field
from utils import (
    clean_df_for_same_sn,
    generate_transfer_history,
    get_silver_blob_gcs_path_from_zip_name,
    prep_tranfer_history_for_bq,
)

logging.basicConfig(level=logging.INFO)

app = FastAPI()


@app.exception_handler(Exception)
async def global_exception_handler(request: Request, exc: Exception):
    """
    This function will catch all exceptions and return a 500 error response
    """
    logging.error(f"Unexpected error: {exc}")
    return JSONResponse(
        status_code=500,
        content={
            "message": f"""
                 An unexpected occurred. Please try again later.
                 {exc}"""
        },
    )


@app.get("/")
def read_root():
    """
    Simple test to check if the server is running
    """
    return "welcome to mdm_transform"


class RequestFile(BaseModel):
    file_dir: str = Field(
        title="Original zip file directory",
        description="File directory in GCS",
        examples="gs://moebd-mdm02-raw-prod/2024-09-10.zip",
        # gs://moebd-bronze-prod/mdm02/2025-04-10
    )


@app.post("/tablet_replace_mapping_cleaning")
def tablet_replace_mapping_cleaning(item: RequestFile):
    """
    Convert multiple files in a folder to a single parquet file
    """
    # extract variables from the request item
    zip_name = item.file_dir.split("/")[-1]
    gcs_path = get_silver_blob_gcs_path_from_zip_name(zip_name)
    if gcs_path is None:
        logging.info(f"No blob found for replace mapping in {zip_name}")
        return JSONResponse(
            status_code=200,
            content={"message": f"No blob found for replace mapping in {zip_name}"},
        )
    df = pd.read_parquet(gcs_path)
    df = clean_df_for_same_sn(df)
    transfer_history = generate_transfer_history(df)

    # if circular transfer is detected, raise an error
    if transfer_history["circular"].any():
        raise ValueError(
            "Circular transfer detected in the data. Please check the transfer history."
        )
    final_df = prep_tranfer_history_for_bq(transfer_history)

    # write the final_df to BigQuery
    client = bigquery.Client(project="twmoe-bigdata-prod")
    table_id = "dw_stage.mdm02_tablet_replace_mapping"
    # truncate table first
    client.query(f"TRUNCATE TABLE `{table_id}`").result()
    job_config = bigquery.LoadJobConfig(
        write_disposition=bigquery.WriteDisposition.WRITE_EMPTY,
        source_format=bigquery.SourceFormat.PARQUET,
    )
    job = client.load_table_from_dataframe(
        final_df,
        table_id,
        job_config=job_config,
    )
    job.result()  # Wait for the job to complete.
    if job.state == "DONE":
        logging.info(f"Data successfully written to {table_id}")

        return JSONResponse(
            status_code=200,
            content={"message": f"Data from {zip_name} successfully written to {table_id}"},
        )
    else:
        logging.error(f"Job: {job.job_id}, failed with state: {job.state}")
        raise Exception(
            f"Job failed with state: {job.state}. Please check the logs for more details."
        )


if __name__ == "__main__":
    import uvicorn

    # this is for local testing
    uvicorn.run("mdm_transform:app", host="0.0.0.0", port=8000, reload=True)
