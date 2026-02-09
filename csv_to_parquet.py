from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("CSV_to_Parquet") \
    .getOrCreate()

cryptos = ["AAVEUSD", "ADAUSD", "BTCUSD", "DOGEUSD", "DOTUSD", "ETHUSD", "SHIBUSD", "SOLUSD", "XLMUSD", "XRPUSD"]
intervals = ["daily", "hour_1", "hour_4", "min_15", "weekly"]

def csv_to_parquet():
    for crypto in cryptos:
        try:
            bronze_path = f"crypto_data/{crypto}/"   
            silver_path = f"silver/{crypto}/"        

            print(f"Reading: {bronze_path}")

            df = spark.read.option("header", "true").option("inferSchema", "true").csv(bronze_path)

            print(f"Reading completed")

            # Save data in parquet format inside silver s3 bucket partitioned by year
            df.write.mode("overwrite").partitionBy("year").parquet(silver_path)

            print(f"Succesful conversion and data saved in: {silver_path}")

        except Exception as e:
            print(f"Processing error {crypto}: {e}")

if __name__ == "__main__":
    csv_to_parquet()