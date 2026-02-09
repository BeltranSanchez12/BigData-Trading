import os
import datetime
import logging
import pandas as pd
import boto3
from TradingviewData import TradingViewData, Interval
from botocore.exceptions import ClientError

# AWS profile session
session = boto3.Session(profile_name='Comillas-BIGDATA-Alumnos-619071322044')
s3_client = session.client('s3')

# Crypto dictionary (each crypto has its own bucket)
crypto_buckets = {
    "BTCUSD": "btc-bucket-cbl",
    "ETHUSD": "eth-bucket-cbl",
    "XRPUSD": "xrp-bucket-cbl",
    "SOLUSD": "sol-bucket-cbl",
    "DOGEUSD": "doge-bucket-cbl",
    "ADAUSD": "ada-bucket-cbl",
    "SHIBUSD": "shb-bucket-cbl",
    "DOTUSD": "dot-bucket-cbl",
    "AAVEUSD": "aave-bucket-cbl",
    "XLMUSD": "xlm-bucket-cbl",
}

# Cryptos and exchanges
cryptos = list(crypto_buckets.keys())

# Intervals
intervals = {
    "daily": Interval.daily,
    "weekly": Interval.weekly,
    "hour_4": Interval.hour_4,
    "hour_1": Interval.hour_1,
    "min_15": Interval.min_15,
}

# Create local directory for crypto data
directory = "crypto_data"
os.makedirs(directory, exist_ok=True)

# TradingView request instance
request = TradingViewData()

def delete_s3_buckets():
    """
    Ask the user if they want to delete all buckets and their content.
    """
    confirm = input("Do you want to DELETE all S3 buckets and their content? (y/n): ").strip().lower()
    
    if confirm == "y":
        for bucket in crypto_buckets.values():
            try:
                print(f"Deleting all objects in {bucket}...")
                objects = s3_client.list_objects_v2(Bucket=bucket)
                if 'Contents' in objects:
                    for obj in objects['Contents']:
                        s3_client.delete_object(Bucket=bucket, Key=obj['Key'])
                
                print(f"Deleting bucket {bucket}...")
                s3_client.delete_bucket(Bucket=bucket)
            except ClientError as e:
                print(f"Could not delete {bucket}: {e}")

def create_bucket(bucket_name, region="us-east-1"):
    """
    Create an S3 bucket in a specified region.

    :param bucket_name: Bucket name
    :param region: AWS region
    :return: True if created successfully, else False
    """
    try:
        if region == "us-east-1":
            s3_client.create_bucket(Bucket=bucket_name)
        else:
            location = {'LocationConstraint': region}
            s3_client.create_bucket(
                Bucket=bucket_name,
                CreateBucketConfiguration=location
            )
        print(f"Created bucket {bucket_name} in {region}")
        return True
    except ClientError as e:
        logging.error(e)
        return False

def create_s3_buckets():
    """
    Check and create S3 buckets if they do not exist.
    """
    region = "eu-south-2"  
    for bucket in crypto_buckets.values():
        try:
            s3_client.head_bucket(Bucket=bucket)
            print(f"Bucket {bucket} already exists.")
        except ClientError:
            create_bucket(bucket, region)

def save_crypto_data_to_csv():
    """
    Download crypto TradingViewData through their API and create CSV files.
    """
    for symbol in cryptos:
        symbol_dir = os.path.join(directory, symbol)
        os.makedirs(symbol_dir, exist_ok=True)

        for interval_name, interval in intervals.items():
            print(f"Gathering data of {symbol} in {interval_name}...")
            df = request.get_hist(
                symbol=symbol,
                exchange="BINANCE",
                interval=interval,
                n_bars=100000  
            )

            if df is not None and not df.empty:
                if "datetime" in df.columns:
                    df["date"] = df["datetime"]
                    df = df.drop(columns=["datetime"])
                
                df["download_time"] = datetime.datetime.now().strftime('%Y-%m-%d %H:%M:%S')

                file_path = os.path.join(symbol_dir, f"{symbol}_{interval_name}.csv")
                df.to_csv(file_path, index=False)
                print(f"Saved data {file_path}")
            else:
                print(f"No data for {symbol} in {interval_name}")

def upload_data_aws():
    """
    Upload CSV data to AWS S3 buckets.
    """
    for symbol in cryptos:
        bucket_name = crypto_buckets[symbol]
        symbol_dir = os.path.join(directory, symbol)

        if not os.path.exists(symbol_dir):
            print(f"No data for {symbol}, skipping...")
            continue

        for file_name in os.listdir(symbol_dir):
            file_path = os.path.join(symbol_dir, file_name)
            s3_folder = file_name.split("_")[1:3]
            s3_folder = "_".join(s3_folder).split(".")[0]
            s3_object_key = f"{s3_folder}/{file_name}"  

            try:
                s3_client.upload_file(file_path, bucket_name, s3_object_key)
                print(f"Uploaded {file_name} to s3://{bucket_name}/{s3_object_key}")
            except Exception as e:
                print(f"Failed uploading {file_name} to S3: {e}")

if __name__ == "__main__":
    print("Starting crypto data processing...\n")

    # Ask if the user wants to delete existing buckets
    delete_s3_buckets()
    
    # Ensure S3 buckets exist
    create_s3_buckets()

    # Download and store crypto data
    save_crypto_data_to_csv()

    # Upload to AWS S3
    upload_data_aws()

    print("\nProcess Finished")
