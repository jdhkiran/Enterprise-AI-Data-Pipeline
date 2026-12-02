# Enterprise ETL Pipeline and Data Quality Monitoring

A Python and PySpark-based data engineering project that processes healthcare records through a Bronze, Silver, and Gold data architecture using Delta Lake. It includes automated data quality checks, validation reporting, quarantine handling, and unit tests.

## Project Overview

This project demonstrates an end-to-end batch ETL workflow using a synthetic healthcare dataset containing 50 patient records.

The pipeline:
- Ingests raw patient data.
- Inspects missing values, duplicates, and invalid records.
- Cleans and transforms data using Pandas and PySpark.
- Stores data in Delta Lake Bronze, Silver, and Gold layers.
- Generates diagnosis-level analytical summaries.
- Monitors data quality and records quality reports.
- Separates records that fail critical validation into a quarantine table.
- Uses automated tests to validate transformation logic.

## Architecture

```mermaid
flowchart TD
    A["Raw Healthcare CSV"] --> B["Data Inspection - Pandas"]
    B --> C["Pandas Data Cleaning"]
    A --> D["PySpark ETL"]
    A --> E["Delta Lake Bronze"]
    E --> F["Delta Lake Silver"]
    F --> G["Delta Lake Gold"]
    E --> H["Data Quality Monitor"]
    H --> I["Quality Report - Delta"]
    H --> J["Quarantine - Delta"]
    G --> K["Diagnosis Summary"]
    L["Pytest"] --> C
```

## Technology Stack

- **Language:** Python
- **Data Processing:** Pandas, PySpark
- **Storage:** Delta Lake, Parquet
- **Testing:** Pytest
- **Development Environment:** Windows 11, VS Code
- **Execution:** Apache Spark local mode

## Data Pipeline

### 1. Data Ingestion and Inspection
- Loads the source CSV dataset.
- Examines schema, data types, missing values, and duplicates.
- Checks basic data validity.

### 2. Data Cleaning
- Removes exact duplicate records.
- Handles duplicate patient IDs.
- Validates age, billing amount, and length of stay.
- Handles missing numeric values using median imputation.
- Saves the cleaned dataset.

### 3. Distributed Processing with PySpark
- Reads the raw CSV data using Spark.
- Applies data cleaning and validation.
- Writes the transformed output.

### 4. Delta Lake Architecture

| Layer | Purpose |
|---|---|
| Bronze | Stores ingested source data |
| Silver | Stores cleaned and validated records |
| Gold | Stores diagnosis-level analytical summaries |

### 5. Data Quality Monitoring

The monitoring process evaluates:
- Total records and fields.
- Missing-value counts.
- Field completeness.
- Duplicate patient IDs.
- Invalid age, billing, and length-of-stay values.
- Record validation pass rate.

It also:
- Saves quality reports in a Delta table.
- Writes records failing critical validation to a quarantine table.
- Retains historical quality report runs.

## Sample Results

| Metric | Result |
|---|---:|
| Source records | 50 |
| Columns | 7 |
| Total fields | 350 |
| Missing fields in Bronze | 3 |
| Field completeness | 99.14% |
| Records passing critical validation | 50 |
| Records failing critical validation | 0 |
| Validation pass rate | 100% |
| Duplicate patient ID groups | 0 |
| Gold diagnosis groups | 8 |

**Note:** The 99.14% completeness score is calculated on the raw Bronze data before cleaning. The 100% validation pass rate means all 50 records passed the implemented critical validation rules; it does not mean the raw data had no missing values.

## Project Structure

```text
enterprise-ai-data-pipeline/
│
├── data/
│   ├── raw/
│   └── processed/
│
├── ingestion/
│   └── inspect_data.py
│
├── transformations/
│   └── clean_data.py
│
├── spark/
│   └── spark_transform.py
│
├── delta_lake/
│   ├── bronze/
│   ├── silver/
│   ├── gold/
│   ├── delta_pipeline.py
│   ├── verify_delta.py
│   ├── data_quality.py
│   └── quality_monitor.py
│
├── tests/
│   └── test_clean_data.py
│
├── docs/
│
├── requirements.txt
├── .gitignore
└── README.md
```

## Running the Project

### 1. Create and activate a virtual environment

```powershell
py -3.10 -m venv .venv
.\.venv\Scripts\Activate.ps1
```

### 2. Install dependencies

```powershell
python -m pip install -r requirements.txt
```

### 3. Configure Hadoop environment for local Spark on Windows

If your local Hadoop utilities are installed at `C:\hadoop`:

```powershell
$env:HADOOP_HOME = "C:\hadoop"
$env:PATH = "C:\hadoop\bin;$env:PATH"
```

### 4. Run the pipeline

```powershell
python -m ingestion.inspect_data
python -m transformations.clean_data
python -m spark.spark_transform
python -m delta_lake.delta_pipeline
python -m delta_lake.verify_delta
python -m delta_lake.quality_monitor
```

### 5. Run automated tests

```powershell
python -m pytest tests/ -v
```

## Testing

The transformation logic is covered by automated tests for:
- Missing-value handling.
- Duplicate record removal.
- Preservation of the original input DataFrame.
- Expected record count.
- Invalid age handling.

Latest recorded test result: **5 tests passed**.

## Limitations and Future Improvements

- Uses a small synthetic dataset for demonstration.
- Runs Spark locally rather than on a distributed cluster.
- Uses median imputation as a demonstration cleaning strategy; production healthcare data requires domain-approved handling.
- Does not currently include Airflow orchestration, cloud deployment, or a deployed AI assistant.

## Purpose

Built as a hands-on data engineering portfolio project to practise ETL development, distributed data processing, Delta Lake storage, data quality monitoring, and automated testing.