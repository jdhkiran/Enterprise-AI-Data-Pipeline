
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, when
from delta import configure_spark_with_delta_pip


def create_spark_session():
    """Create a Spark session with Delta Lake support."""

    builder = (
        SparkSession.builder
        .appName("PatientDataQualityChecks")
        .master("local[*]")
        .config(
            "spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension"
        )
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
    )

    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    return spark


def main():
    spark = create_spark_session()

    try:
        print("\n===================================")
        print("      DATA QUALITY CHECKS")
        print("===================================")

        # Read raw patient records from the Bronze Delta table
        df = (
            spark.read
            .format("delta")
            .load("delta_lake/bronze/patients")
        )

        # 1. Total record count
        total_records = df.count()

        print("\n--- TOTAL RECORDS ---")
        print("Total records:", total_records)

        # 2. Missing value checks
        print("\n--- MISSING VALUES ---")

        missing_checks = df.select([
            count(
                when(col(column).isNull(), 1)
            ).alias(column)
            for column in df.columns
        ])

        missing_checks.show(truncate=False)

        # 3. Duplicate patient ID checks
        print("\n--- DUPLICATE PATIENT IDs ---")

        duplicate_ids = (
            df.groupBy("patient_id")
            .count()
            .filter(col("count") > 1)
        )

        duplicate_ids.show(truncate=False)

        duplicate_count = duplicate_ids.count()

        print("Duplicate patient ID groups:", duplicate_count)

        # 4. Invalid value checks
        print("\n--- INVALID VALUES ---")

        invalid_checks = df.select(
            count(
                when(
                    (col("age") < 0) | (col("age") > 120),
                    1
                )
            ).alias("invalid_age"),

            count(
                when(col("billing_amount") < 0, 1)
            ).alias("negative_billing"),

            count(
                when(col("length_of_stay") < 0, 1)
            ).alias("negative_length_of_stay")
        )

        invalid_checks.show(truncate=False)

        print("\n===================================")
        print("   DATA QUALITY CHECKS COMPLETED")
        print("===================================")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
