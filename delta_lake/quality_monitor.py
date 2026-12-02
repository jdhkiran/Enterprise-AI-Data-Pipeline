import os
import sys
# Ensure Spark workers use the active virtual environment Python
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, count, when, lit, concat_ws,
    current_timestamp, sum as spark_sum
)
from pyspark.sql.window import Window
from delta import configure_spark_with_delta_pip


BASE_PATH = "delta_lake"
BRONZE_PATH = f"{BASE_PATH}/bronze/patients"
REPORT_PATH = f"{BASE_PATH}/gold/quality_report"
QUARANTINE_PATH = f"{BASE_PATH}/quarantine/patients"


def create_spark_session():
    builder = (
        SparkSession.builder
        .appName("EnterpriseDataQualityMonitor")
        .master("local[*]")
        .config(
            "spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension"
        )
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        .config("spark.sql.shuffle.partitions", "4")
    )

    return configure_spark_with_delta_pip(builder).getOrCreate()


def main():
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("ERROR")

    print("\n========== DATA QUALITY MONITOR ==========\n")

    df = spark.read.format("delta").load(BRONZE_PATH)

    total_records = df.count()
    total_columns = len(df.columns)
    total_fields = total_records * total_columns

    # Detect duplicate IDs using Spark window functions
    window = Window.partitionBy("patient_id")

    checked = df.withColumn(
        "_id_count", count("*").over(window)
    )

    # Build critical validation failure reasons
    checked = checked.withColumn(
        "quarantine_reason",
        concat_ws(
            "; ",
            when(col("patient_id").isNull(), lit("Missing patient_id")),
            when(
                (col("age") < 0) | (col("age") > 120),
                lit("Invalid age")
            ),
            when(
                col("billing_amount") < 0,
                lit("Negative billing amount")
            ),
            when(
                col("length_of_stay") < 0,
                lit("Negative length of stay")
            ),
            when(
                (col("patient_id").isNotNull()) &
                (col("_id_count") > 1),
                lit("Duplicate patient_id")
            )
        )
    )

    failed = checked.filter(col("quarantine_reason") != "")
    passed = checked.filter(col("quarantine_reason") == "")

    failed_count = failed.count()
    passed_count = passed.count()

    # Missing-value metrics
    missing_expressions = [
        count(when(col(c).isNull(), 1)).alias(c)
        for c in df.columns
    ]

    missing_row = df.agg(*missing_expressions).first().asDict()
    missing_fields = sum(missing_row.values())

    completeness = (
        ((total_fields - missing_fields) / total_fields) * 100
        if total_fields else 100.0
    )

    # Count duplicate ID groups
    duplicate_groups = (
        df.filter(col("patient_id").isNotNull())
        .groupBy("patient_id")
        .count()
        .filter(col("count") > 1)
        .count()
    )

    pass_rate = (
        (passed_count / total_records) * 100
        if total_records else 100.0
    )

    print(f"Total records: {total_records}")
    print(f"Total columns: {total_columns}")
    print(f"Total fields: {total_fields}")
    print(f"Missing fields: {missing_fields}")
    print(f"Field completeness: {completeness:.2f}%")
    print(f"Passed records: {passed_count}")
    print(f"Failed records: {failed_count}")
    print(f"Validation pass rate: {pass_rate:.2f}%")
    print(f"Duplicate ID groups: {duplicate_groups}")

    # Create one-row quality report
    report = spark.createDataFrame(
        [(
            total_records,
            total_columns,
            total_fields,
            missing_fields,
            round(completeness, 2),
            passed_count,
            failed_count,
            round(pass_rate, 2),
            duplicate_groups
        )],
        [
            "total_records",
            "total_columns",
            "total_fields",
            "missing_fields",
            "completeness_percentage",
            "passed_records",
            "failed_records",
            "validation_pass_rate",
            "duplicate_id_groups"
        ]
    ).withColumn("run_timestamp", current_timestamp())

    report.write.format("delta").mode("append").save(REPORT_PATH)

    # Save current run's failed records
    quarantine = (
        failed.drop("_id_count")
        .withColumn("quarantined_at", current_timestamp())
    )

    quarantine.write.format("delta").mode("overwrite").save(
        QUARANTINE_PATH
    )

    print("\nQuality report saved.")
    print("Quarantine table saved.")
    print("\n========== MONITORING COMPLETED ==========\n")

    spark.stop()


if __name__ == "__main__":
    main()
