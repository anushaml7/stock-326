import json
import requests
import pandas as pd
import boto3
from io import StringIO
from datetime import datetime
import Consonants as con

sns = boto3.client("sns", region_name="eu-north-1")
ssm = boto3.client("ssm", region_name="eu-north-1")


def send_sns_success():
    success_sns_arn = ssm.get_parameter(Name=con.SUCCESSNOTIFICATIONARN, WithDecryption=True)["Parameter"]["Value"]
    component_name = con.COMPONENT_NAME
    env = ssm.get_parameter(Name=con.ENVIRONMENT, WithDecryption=True)['Parameter']['Value']
    success_msg = con.SUCCESS_MSG
    sns_message = (f"{component_name} :  {success_msg}")
    print(sns_message, 'text')
    succ_response = sns.publish(TargetArn=success_sns_arn,Message=json.dumps({'default': json.dumps(sns_message)}),
        Subject= env + " : " + component_name,MessageStructure="json")
    return succ_response
        
def send_error_sns(msg):
    error_sns_arn = ssm.get_parameter(Name=con.ERRORNOTIFICATIONARN)["Parameter"]["Value"]
    env = ssm.get_parameter(Name=con.ENVIRONMENT, WithDecryption=True)['Parameter']['Value']
    error_message=con.ERROR_MSG+msg
    component_name = con.COMPONENT_NAME
    sns_message = (f"{component_name} : {error_message}")
    err_response = sns.publish(TargetArn=error_sns_arn,Message=json.dumps({'default': json.dumps(sns_message)}),    Subject=env + " : " + component_name,
        MessageStructure="json")
    return err_response

def lambda_handler(event, context):
    s3 = boto3.client("s3")
    bucket_name = "anusha-stock-api"
    
    try:
        # STEP 1 — GitHub API URL
        url = "https://api.github.com/repos/squareshift/stock_analysis/contents"
        
        # STEP 2 — Get file list
        response = requests.get(url)
        response.raise_for_status()
        files = response.json()
        
        # STEP 3 — Extract CSV URLs
        csv_files = [f["download_url"] for f in files if f["name"].endswith(".csv")]
        
        # Last file used as sector mapping
        sector_file = csv_files.pop()
        
        # STEP 4 — Read sector file
        sector_response = requests.get(sector_file)
        sector_df = pd.read_csv(StringIO(sector_response.text))
        
        # STEP 5 — Read all stock files
        dataframes = []
        for file_url in csv_files:
            symbol = file_url.split("/")[-1].replace(".csv", "")
            file_response = requests.get(file_url)
            df = pd.read_csv(StringIO(file_response.text))
            df["Symbol"] = symbol
            dataframes.append(df)
        
        combined_df = pd.concat(dataframes, ignore_index=True)
        
        # STEP 6 — Merge with sector info
        merged_df = pd.merge(combined_df, sector_df, on="Symbol", how="left")
        
        # STEP 7 — Convert timestamp
        merged_df["timestamp"] = pd.to_datetime(merged_df["timestamp"])
        
        # STEP 8 — Time Filter
        filtered_df = merged_df[
            (merged_df["timestamp"] >= "2021-01-01") &
            (merged_df["timestamp"] <= "2021-05-26")
        ]
        
        # STEP 9 — Aggregate only selected sectors
        list_sector = ["TECHNOLOGY", "FINANCE"]
        
        result_time = filtered_df.groupby("Sector").agg({
            "open": "mean",
            "close": "mean",
            "high": "max",
            "low": "min",
            "volume": "mean"
        }).reset_index()
        
        result_time = result_time.rename(columns={
            "open": "aggregate_open",
            "close": "aggregate_close",
            "high": "aggregate_high",
            "low": "aggregate_low",
            "volume": "aggregate_volume"
        })
        
        result_time = result_time[result_time["Sector"].isin(list_sector)]
        
        # ✅ Folder naming logic
        now = datetime.now()
        date_folder = now.strftime("%y-%m-%d")
        time_stamp = now.strftime("%H-%M-%S")
        
        # Success folder
        output_key = f"success/{date_folder}/raw_data-{time_stamp}.csv"
        
        # Save to S3
        csv_buffer = StringIO()
        result_time.to_csv(csv_buffer, index=False)
        s3.put_object(Bucket=bucket_name, Key=output_key, Body=csv_buffer.getvalue())
        #send_sns_success()        

        # Transformed output folder
        transformed_key = f"transformed/{date_folder}/transformed-{time_stamp}.csv"
        s3.put_object(Bucket=bucket_name, Key=transformed_key, Body=csv_buffer.getvalue())
        send_sns_success()
        
        return {
            "statusCode": 200,
            "body": json.dumps({
                "message": "Final output saved to S3",
                "success_path": f"s3://{bucket_name}/{output_key}",
                "transformed_path": f"s3://{bucket_name}/{transformed_key}",
                "preview": result_time.to_dict(orient="records")
            })
        }
    
    except Exception as e:
        # Failure folder
        now = datetime.now()
        date_folder = now.strftime("%y-%m-%d")
        time_stamp = now.strftime("%H-%M-%S")
        
        failure_key = f"failure/{date_folder}/message-{time_stamp}.txt"
        s3.put_object(Bucket=bucket_name, Key=failure_key, Body=str(e))
        print(e)
        msg=str(e)
        send_error_sns(msg)
        
        return {
            "statusCode": 500,
            "body": json.dumps({
                "error": str(e),
                "failure_path": f"s3://{bucket_name}/{failure_key}"
            })
        }
