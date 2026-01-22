import datetime
import hashlib
import logging

import pandas as pd
import pytz
from google.cloud import storage


def get_silver_blob_gcs_path_from_zip_name(
    zip_name: str, table_name: str = "tablet_replace_mapping"
) -> pd.DataFrame:
    """
    Get the blob name from the zip file name
    """
    if not zip_name.endswith(".zip"):
        raise ValueError("The zip file name must end with .zip")
    client = storage.Client()
    bucket = client.get_bucket("moebd-silver-prod")
    blobs = [
        blob.name for blob in bucket.list_blobs(prefix=f"mdm02/{table_name}/batch_m={zip_name}")
    ]
    if len(blobs) == 1:
        blob_name = blobs[0]
        return f"gs://{bucket.name}/{blob_name}"
    elif len(blobs) == 0:
        return None
    else:
        raise ValueError(f"Expected exactly one blob, but found {len(blobs)} blobs: {blobs}")


def clean_df_for_same_sn(df: pd.DataFrame) -> pd.DataFrame:
    same_serial_count = df[df["serialNumber"] == df["EX_SN"]].shape[0]
    logging.info(f"Number of rows where serialNumber equals EX_SN: {same_serial_count}")
    df_cleaned = df[df["serialNumber"] != df["EX_SN"]]
    df_cleaned = df_cleaned.sort_values(by=["dates"])
    logging.info(f"Number of rows after cleaning: {df_cleaned.shape[0]}")
    return df_cleaned


def generate_transfer_history(df: pd.DataFrame) -> pd.DataFrame:
    # loop through each SN and trace their transfer history
    # each log should include the serial number, EX_SN, and start and end dates of the transfer

    # here is the logic to trace the transfer history
    # create a dataframe to store the transfer history
    transfer_history = pd.DataFrame(
        columns=[
            "serialNumber",
            "EX_SN",
            "origin_SN",
            "start_date",
            "end_date",
            "circular",
            "batch_m",
        ]
    )
    # loop through the EX_SN, if EX_SN is already in the transfer history, then continue
    # insert the serialNumber, EX_SN, and dates into the transfer history.
    #
    # when orgin_SN as EX_SN, and start_date as the first date of the transfer, end_date as None
    # check if serialNumber exist in df_cleaned as EX_SN with dates the same or after the end_date,
    # if so, then update the end_date to the date of the new transfer
    #
    # and also insert the new serialNumber, EX_SN, and dates into the transfer history
    # with origin_SN as the original EX_SN,
    # start_date as the date of the new transfer,
    # end_date as None

    # continue this process until there are no more transfers for the serialNumber
    # if circular transfer is detected, then stop and mark the transfer history as circular
    for index, row in df.iterrows():
        serial_number = row["serialNumber"]
        ex_sn = row["EX_SN"]
        date = row["dates"]
        batch_m = row["batch_m"]
        # check if this data is already in transfer_history
        if (
            transfer_history[
                (transfer_history["serialNumber"] == serial_number)
                & (transfer_history["EX_SN"] == ex_sn)
                & (transfer_history["start_date"] == date)
            ].shape[0]
            > 0
        ):
            continue
        connected_history = pd.DataFrame(
            columns=[
                "serialNumber",
                "EX_SN",
                "origin_SN",
                "start_date",
                "end_date",
                "circular",
                "batch_m",
            ]
        )
        connected_history = pd.concat(
            [
                connected_history,
                pd.DataFrame(
                    [[serial_number, ex_sn, ex_sn, date, None, None, batch_m]],
                    columns=connected_history.columns,
                ),
            ],
            ignore_index=True,
        )

        while True:
            next_transfer: pd.DataFrame = df[(df["EX_SN"] == serial_number) & (df["dates"] >= date)]
            if next_transfer.empty:
                break
            next_row = next_transfer.iloc[0]
            serial_number = next_row["serialNumber"]
            ex_sn = next_row["EX_SN"]
            date = next_row["dates"]
            if (
                transfer_history[
                    (transfer_history["serialNumber"] == serial_number)
                    & (transfer_history["EX_SN"] == ex_sn)
                    & (transfer_history["start_date"] == date)
                ].shape[0]
                > 0
            ):
                continue
            # check if the current transfer is circular
            # (if the exact same data is already in the transfer history)
            if (
                connected_history[
                    (connected_history["serialNumber"] == serial_number)
                    & (connected_history["EX_SN"] == ex_sn)
                    & (connected_history["start_date"] == date)
                ].shape[0]
                > 0
            ):
                # mark the transfer history as circular
                connected_history["circular"] = True

                print(f"{date}, Circular transfer detected for serialNumber: {serial_number}")
                break

            # update the end_date of the previous transfer
            connected_history.loc[connected_history["serialNumber"] == ex_sn, "end_date"] = date

            # insert the new transfer
            connected_history = pd.concat(
                [
                    connected_history,
                    pd.DataFrame(
                        [[serial_number, ex_sn, row["EX_SN"], date, None, None, batch_m]],
                        columns=connected_history.columns,
                    ),
                ],
                ignore_index=True,
            )
        transfer_history = pd.concat([transfer_history, connected_history], ignore_index=True)
    return transfer_history


def prep_tranfer_history_for_bq(transfer_history: pd.DataFrame) -> pd.DataFrame:
    """
    Prepare the transfer history for BigQuery
    """
    transfer_history.drop(columns=["circular"], inplace=True)
    transfer_history.rename(
        columns={
            "origin_SN": "origin_sn_m",
            "start_date": "start_date_m",
            "end_date": "end_date_m",
        },
        inplace=True,
    )
    transfer_history["end_date_m"].fillna(
        "2100-12-31", inplace=True
    )  # fill NaN end_date with a far future date

    transfer_history["start_date_m"] = pd.to_datetime(transfer_history["start_date_m"])
    transfer_history["end_date_m"] = pd.to_datetime(transfer_history["end_date_m"])
    # write the transfer history to bigquery

    transfer_history["created_date_m"] = datetime.datetime.now(pytz.timezone("Asia/Taipei"))
    transfer_history["pk_indicator_m"] = transfer_history.apply(
        lambda row: hashlib.sha256(
            f"{row['serialNumber']}{row['EX_SN']}{row['start_date_m']}".encode()
        ).hexdigest(),
        axis=1,
    )
    transfer_history["data_id_m"] = transfer_history["pk_indicator_m"]
    return transfer_history
