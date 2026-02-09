from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, lag, when, stddev
from pyspark.sql.window import Window
import pyspark.sql.functions as F

# Inicializar la sesión de Spark en AWS Glue
spark = SparkSession.builder.appName("TechnicalIndicators").getOrCreate()

silver_path = "silver/{crypto}/"    # Ruta de la capa plata
gold_path = "gold/{crypto}/"        # Ruta de la capa oro
cryptos = ["AAVEUSD", "ADAUSD", "BTCUSD", "DOGEUSD", "DOTUSD", "ETHUSD", "SOLUSD", "XLMUSD", "XRPUSD"]
periods_sma = [50, 100, 200]

def load_silver_data(crypto):
    return spark.read.parquet(silver_path.format(crypto=crypto))

# SMA 
def calculate_sma(df, window=200):
    window_spec = Window.partitionBy("symbol").orderBy("date").rowsBetween(-window, 0)
    return df.withColumn(f"SMA_{window}", avg("close").over(window_spec))

# EMA 
def calculate_ema(df, window=9):
    alpha = 2 / (window + 1)  

    window_spec = Window.partitionBy("symbol").orderBy("date")

    df = df.withColumn(f"EMA_{window}", 
        when(lag(f"EMA_{window}").over(window_spec).isNull(), col("close"))
        .otherwise((col("close") * alpha) + (lag(f"EMA_{window}").over(window_spec) * (1 - alpha)))
    )

    return df

# RSI 
def calculate_rsi(df, window=14):
    window_spec = Window.partitionBy("symbol").orderBy("date")

    df = df.withColumn("delta", col("close") - lag("close").over(window_spec))
    df = df.withColumn("gain", when(col("delta") > 0, col("delta")).otherwise(0))
    df = df.withColumn("loss", when(col("delta") < 0, -col("delta")).otherwise(0))

    avg_window = Window.partitionBy("symbol").orderBy("date").rowsBetween(-window, 0)
    df = df.withColumn("avg_gain", avg("gain").over(avg_window))
    df = df.withColumn("avg_loss", avg("loss").over(avg_window))

    df = df.withColumn("rs", col("avg_gain") / col("avg_loss"))
    df = df.withColumn("RSI", 100 - (100 / (1 + col("rs"))))

    return df.drop("delta", "gain", "loss", "avg_gain", "avg_loss", "rs")

# MACD 
def calculate_macd(df):
    df = calculate_ema(df, 12)
    df = calculate_ema(df, 26)

    df = df.withColumn("MACD", col("EMA_12") - col("EMA_26"))

    df = calculate_ema(df, 9)
    df = df.withColumn("Signal", col("EMA_9"))

    return df

# BB
def calculate_bollinger_bands(df, window=20):    
    window_spec = Window.partitionBy("symbol").orderBy("date").rowsBetween(-window, 0)
    
    df = calculate_sma(df, window=window)

    df = df.withColumn("stddev", stddev("close").over(window_spec))
    
    df = df.withColumn("Bollinger_Upper", col("sma_20") + (col("stddev") * 2))
    df = df.withColumn("Bollinger_Lower", col("sma_20") - (col("stddev") * 2))
    
    return df.drop("stddev") 

# Signals
def add_trading_signals(df):
    df = df.withColumn(
        "signal",
        when((col("RSI") < 30) & (col("MACD") > 0), "BUY")
        .when((col("RSI") > 70) & (col("MACD") < 0), "SELL")
        .otherwise("HOLD")
    )
    return df

def process_crypto(crypto):
    df = load_silver_data(crypto)
    
    for p in periods_sma:
        df = calculate_sma(df, window=p)
    
    df = calculate_ema(df)
    df = calculate_rsi(df)
    df = calculate_macd(df)
    df = calculate_bollinger_bands(df, 20)

    df = add_trading_signals(df)

    return df

def save_gold_data(df, crypto):
    df.write.mode("overwrite").partitionBy("year").parquet(gold_path.format(crypto=crypto))
    print(f"Datos guardados en {gold_path.format(crypto=crypto)}")

if __name__ == "__main__":
    for crypto in cryptos:
        df_final = process_crypto(crypto)
        save_gold_data(df_final, crypto)
