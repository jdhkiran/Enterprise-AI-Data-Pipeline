
from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip


def main():
    builder = (
        SparkSession.builder
        .appName("VerifyDeltaLake")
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

    tables = {
        "BRONZE": "delta_lake/bronze/patients",
        "SILVER": "delta_lake/silver/patients",
        "GOLD": "delta_lake/gold/diagnosis_summary"
    }

    for layer, path in tables.items():
        print(f"\n========== {layer} TABLE ==========")

        df = spark.read.format("delta").load(path)

        print("Record count:", df.count())
        print("Schema:")
        df.printSchema()

        print("Sample records:")
        df.show(5, truncate=False)

    spark.stop()


if __name__ == "__main__":
    main()
