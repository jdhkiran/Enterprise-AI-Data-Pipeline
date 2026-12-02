
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    when,
    count,
    sum as spark_sum,
    avg
)
from delta import configure_spark_with_delta_pip


def create_spark_session():

    builder = (
        SparkSession.builder
        .appName("HealthcareDeltaLakePipeline")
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

    return configure_spark_with_delta_pip(builder).getOrCreate()


def main():

    spark = create_spark_session()
    spark.sparkContext.setLogLevel("ERROR")

    print("\n===== DELTA LAKE PIPELINE STARTED =====")

    # BRONZE: Load and preserve raw source records
    raw_df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv("data/raw/patients.csv")
    )

    bronze_path = "delta_lake/bronze/patients"

    raw_df.write.format("delta").mode("overwrite").save(bronze_path)

    print("\nBRONZE LAYER CREATED")
    print("Raw records:", raw_df.count())

    # SILVER: Clean and validate data
    df = raw_df.dropDuplicates()

    numeric_columns = [
        "age",
        "billing_amount",
        "length_of_stay"
    ]

    for column in numeric_columns:
        df = df.withColumn(column, col(column).cast("double"))

    df = df.withColumn(
        "age",
        when((col("age") < 0) | (col("age") > 120), None)
        .otherwise(col("age"))
    )

    df = df.withColumn(
        "billing_amount",
        when(col("billing_amount") < 0, None)
        .otherwise(col("billing_amount"))
    )

    df = df.withColumn(
        "length_of_stay",
        when(col("length_of_stay") < 0, None)
        .otherwise(col("length_of_stay"))
    )

    medians = {}

    for column in numeric_columns:
        values = df.approxQuantile(column, [0.5], 0.01)
        if values:
            medians[column] = values[0]

    df = df.fillna(medians)

    df = (
        df.withColumn("age", col("age").cast("int"))
        .withColumn(
            "length_of_stay",
            col("length_of_stay").cast("int")
        )
    )

    silver_path = "delta_lake/silver/patients"

    df.write.format("delta").mode("overwrite").save(silver_path)

    print("\nSILVER LAYER CREATED")
    print("Cleaned records:", df.count())

    # GOLD: Create diagnosis-level business metrics
    gold_df = (
        df.groupBy("diagnosis")
        .agg(
            count("*").alias("patient_count"),
            spark_sum("billing_amount").alias("total_billing"),
            avg("billing_amount").alias("average_billing"),
            avg("length_of_stay").alias("average_length_of_stay")
        )
    )

    gold_path = "delta_lake/gold/diagnosis_summary"

    gold_df.write.format("delta").mode("overwrite").save(gold_path)

    print("\nGOLD LAYER CREATED")
    gold_df.show(truncate=False)

    print("\n===== DELTA LAKE PIPELINE COMPLETED =====")

    spark.stop()


if __name__ == "__main__":
    main()
