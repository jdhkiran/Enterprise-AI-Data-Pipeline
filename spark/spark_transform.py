
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when


def main():

    # 1. Create Spark session
    spark = (
        SparkSession.builder
        .master("local[*]")
        .appName("PatientDataTransformation")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    print("\n===== SPARK ETL PIPELINE STARTED =====")

    # 2. Read raw dataset
    df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv("data/raw/patients.csv")
    )

    print("\nRAW DATA")
    df.show(5)

    print("Original record count:", df.count())

    # 3. Remove exact duplicate rows
    df = df.dropDuplicates()

    # 4. Convert numeric columns to appropriate types
    numeric_columns = ["age", "billing_amount", "length_of_stay"]

    for column in numeric_columns:
        df = df.withColumn(column, col(column).cast("double"))

    # 5. Identify invalid values and replace with null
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

    # 6. Calculate median values for missing data
    medians = {}

    for column in numeric_columns:
        values = df.approxQuantile(column, [0.5], 0.01)
        if values:
            medians[column] = values[0]

    # 7. Fill missing values
    df = df.fillna(medians)

    # 8. Convert cleaned columns to final data types
    df = (
        df.withColumn("age", col("age").cast("int"))
        .withColumn(
            "length_of_stay",
            col("length_of_stay").cast("int")
        )
    )

    # 9. Validate cleaned dataset
    print("\nCLEANED DATA")
    df.show(10)

    print("Cleaned record count:", df.count())

    print("\nREMAINING MISSING VALUES")

    for column in df.columns:
        missing = df.filter(col(column).isNull()).count()
        print(f"{column}: {missing}")

    # 10. Save processed data
    output_path = "data/processed/spark_patients"

    df.write.mode("overwrite").option(
        "header", True
    ).csv(output_path)

    print("\nProcessed data saved to:", output_path)
    print("\n===== SPARK ETL PIPELINE COMPLETED =====")

    spark.stop()


if __name__ == "__main__":
    main()
