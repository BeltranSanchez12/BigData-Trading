# 🪙 Trading-BigData

This project was developed by **Luis Gervás**, **Beltrán Sánchez**, and **Carlos González** as part of a **crypto-trading analytics system built on AWS**.  
Its main goal is to enable the **extraction, transformation, storage, and analysis of financial market data** from *TradingView*, following a modern *Data Lake* architecture.

---

## 🚀 Overview

The repository implements a **complete data pipeline** for cryptocurrency analytics — from raw data ingestion to technical indicator computation and metric generation.

The system is organized into the classic three **Data Lake layers**:
- **Bronze:** raw data ingested directly from *TradingView*.  
- **Silver:** cleaned and transformed data stored in **Parquet** format for optimized analytics.  
- **Gold:** enriched data with **technical indicators** and **financial KPIs**, ready for reporting and visualization.

---

## 🧩 Repository Structure

| File / Script | Description |
|----------------|-------------|
| `layer_bucket_organization.py` | Creates the S3 bucket structure (bronze, silver, gold) and uploads data to the bronze layer. |
| `csv_to_parquet.py` | Converts raw CSV data to **Parquet** format and uploads it to the silver layer. |
| `calculate_technical_indicators.py` | Computes technical indicators (RSI, MACD, Bollinger Bands, etc.) and generates new financial KPIs. |
| `data_catalog.py` | Configures and updates the **AWS Glue crawler** to catalog data in the Data Lake. |
| `load_data.py` | Handles initial data ingestion from *TradingView* and uploads it to S3. |
| `producer.py` | Implements production logic and data streaming toward storage systems. |
| `timestream.py` | Manages time series data storage in **AWS Timestream** for historical analysis. |
| `main.py` | Main pipeline entry point. Modified to include the `year` partition column. |

---

## 🧠 Data Flow

1. **Ingestion:** Fetch data from *TradingView* and store it in the bronze layer (S3).  
2. **Transformation:** Convert to Parquet, clean, and normalize the data (silver layer).  
3. **Enrichment:** Compute technical indicators and generate KPIs (gold layer).  
4. **Cataloging:** Automatically update the data catalog using **AWS Glue**.  
5. **Time Series Storage:** Store metrics in **AWS Timestream** for time-based analytics.

---

## ☁️ Technologies Used

- **Language:** Python 3.x  
- **AWS Services:**
  - S3 (Data Lake)
  - Glue (Data Catalog)
  - Timestream (Time Series Database)
  - IAM (Access Management)
- **Main Libraries:**
  - `pandas`, `numpy`
  - `pyarrow`, `fastparquet`
  - `boto3` (AWS SDK for Python)
  - `ta` (Technical Analysis indicators)

---

## 📈 Technical Indicators

The `calculate_technical_indicators.py` module computes several market indicators, including:

- **Trend:** SMA, EMA, MACD  
- **Volatility:** Bollinger Bands, ATR  
- **Momentum:** RSI, Stochastic Oscillator  
- **Volume:** On-Balance Volume (OBV)

---
