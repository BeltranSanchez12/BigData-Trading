import boto3
import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import year, col

# Initialize the session
session = boto3.Session(profile_name='Comillas-BIGDATA-Alumnos-619071322044')
s3_client = session.client("s3")

# Define the buckets
buckets = {
    "bronze": "bronze-crypto-data",
    "silver": "silver-crypto-data",
    "gold": "gold-crypto-data",
}

cryptos = ["AAVEUSD", "ADAUSD", "BTCUSD", "DOGEUSD", "DOTUSD", "ETHUSD", "SHIBUSD", "SOLUSD", "XLMUSD" "XRPUSD"]
intervals = ["daily", "hour_1", "hour_4", "min_15", "weekly"]

def create_s3_buckets():
    for _, bucket_name in buckets.items():
        try:
            s3_client.create_bucket(
                Bucket=bucket_name,
                CreateBucketConfiguration={'LocationConstraint': 'eu-south-2'}
            )
            print(f"Bucket created: {bucket_name}")
        except s3_client.exceptions.BucketAlreadyOwnedByYou:
            print(f"Bucket with name {bucket_name} already exists.")
        except Exception as e:
            print(f"Fail to create the bucket {bucket_name}: {e}")

def upload_files_to_bronze():
    for crypto in os.listdir("crypto_data"):  
        crypto_path = os.path.join("crypto_data", crypto)
        
        if os.path.isdir(crypto_path):  
            for file_name in os.listdir(crypto_path):  
                file_path = os.path.join(crypto_path, file_name)
                s3_key = f"{crypto}/{file_name}"  
                
                try:
                    s3_client.upload_file(file_path, buckets['bronze'], s3_key)
                    print(f"Uploaded: {file_name} to s3://{buckets['bronze']}/{s3_key}")
                except Exception as e:
                    print(f"Failed uploading {file_name}: {e}")


if __name__ == "__main__":
    # Create the three layer buckets
    create_s3_buckets()
    upload_files_to_bronze()