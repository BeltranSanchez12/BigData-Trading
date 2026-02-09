import boto3

# AWS profile session
session = boto3.Session(profile_name='Comillas-BIGDATA-Alumnos-619071322044')
glue_client = session.client('glue')

database_name = "trade_data_imat3b05"
crawler_name = "crypto_data_crawler"
crypto_buckets = [
    "s3://btc-bucket-cbl/",
    "s3://eth-bucket-cbl/",
    "s3://xrp-bucket-cbl/",
    "s3://sol-bucket-cbl/",
    "s3://doge-bucket-cbl/",
    "s3://ada-bucket-cbl/",
    "s3://shb-bucket-cbl/",
    "s3://dot-bucket-cbl/",
    "s3://aave-bucket-cbl/",
    "s3://xlm-bucket-cbl/"
] 

def create_glue_crawler():
    try:
        s3_targets = [{'Path': bucket} for bucket in crypto_buckets]

        glue_client.create_crawler(
            Name=crawler_name,
            Role="arn:aws:iam::619071322044:role/AWSGlueServiceRole",  
            DatabaseName=database_name,
            Targets={'S3Targets': s3_targets},
            TablePrefix="trade_data_",
            SchemaChangePolicy={
                'UpdateBehavior': 'UPDATE_IN_DATABASE',
                'DeleteBehavior': 'LOG'
            }
        )
        print(f"Crawler {crawler_name} creado correctamente.")

    except glue_client.exceptions.AlreadyExistsException:
        print(f"El crawler {crawler_name} ya existe.")

def start_glue_crawler():
    try:
        glue_client.start_crawler(Name=crawler_name)
        print(f"Crawler {crawler_name} iniciado correctamente.")

    except glue_client.exceptions.CrawlerRunningException:
        print(f"El crawler {crawler_name} ya está en ejecución.")

if __name__ == "__main__":
    create_glue_crawler()
    start_glue_crawler()