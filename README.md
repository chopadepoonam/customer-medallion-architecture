# Customer Data Pipeline using Medallion Architecture

An end-to-end Azure Data Engineering project implementing the **Medallion Architecture (Bronze, Silver, Gold)** using **Azure Data Factory**, **Azure Data Lake Storage Gen2**, and **Azure Databricks**.

---

## 📌 Overview

This project demonstrates how customer data is ingested, transformed, and curated using Azure services. The pipeline follows the Medallion Architecture to improve data quality at each stage, resulting in analytics-ready datasets.

---

## 🏗️ Architecture

```
Source CSV
    │
    ▼
Azure Data Factory
(Copy Activity)
    │
    ▼
Bronze Layer
(Raw Data)
    │
    ▼
Azure Databricks
(PySpark Transformations)
    │
    ▼
Silver Layer
(Cleansed Data)
    │
    ▼
Gold Layer
(Business Ready Data)
```

---

## 🛠️ Tech Stack

- Azure Data Factory
- Azure Data Lake Storage Gen2
- Azure Databricks
- PySpark
- Delta Lake
- Git & GitHub

---

## 📂 Medallion Layers

### 🥉 Bronze
- Stores raw customer data.
- Data is loaded using **ADF Copy Activity**.
- No transformations are applied.

### 🥈 Silver
- Cleans and validates customer data.
- Removes duplicates and null values.
- Standardizes data using **PySpark**.

### 🥇 Gold
- Creates curated datasets for reporting and analytics.
- Business-ready data for BI tools and dashboards.

---

## 🔄 Pipeline Workflow

1. Customer CSV files are ingested using **Azure Data Factory Copy Activity**.
2. Raw data is stored in the **Bronze** layer.
3. Azure Databricks cleans and transforms the data.
4. Processed data is stored in the **Silver** layer.
5. Business-ready datasets are generated in the **Gold** layer.

---

## 📁 Project Structure

```
Customer-Medallion-Architecture/
│
├── adf/
│   ├── copy_activity_pipeline.json/
├── notebooks/
│   ├── cusomer-cleaned-data.ipynb/
├── data/
│   ├── Customers.csv/
└── README.md
```

---

## ✨ Key Features

- End-to-End Azure Data Pipeline
- Medallion Architecture
- Azure Data Factory Orchestration
- Azure Databricks Transformations
- PySpark Data Processing
- Scalable Layered Data Architecture

---

## 👩‍💻 Author

**Poonam Chopade**

Aspiring Azure Data Engineer | Azure Data Factory | Azure Databricks | PySpark | SQL
