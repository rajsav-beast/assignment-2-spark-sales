from pathlib import Path
import sys

from pyspark.sql import SparkSession, functions as F


def main():
    project_dir = Path(__file__).resolve().parents[1]
    csv_path = project_dir / "data" / "sales_transactions.csv"

    spark = (
        SparkSession.builder
        .appName("Sales Data Processing and Business Intelligence")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        # Read as strings first so that malformed values can be reported.
        raw = (
            spark.read
            .option("header", True)
            .option("inferSchema", False)
            .csv(str(csv_path))
        )

        print("=== Dataset schema ===")
        raw.printSchema()
        print(f"Rows read: {raw.count()}")

        sales = (
            raw
            .withColumn("Quantity Sold", F.col("Quantity Sold").cast("int"))
            .withColumn("Unit Price", F.col("Unit Price").cast("double"))
            .withColumn(
                "Transaction Date",
                F.to_date(F.col("Transaction Date"), "yyyy-MM-dd"),
            )
        )

        required_text_fields = [
            "Transaction ID", "Product Name", "Category", "Store Location"
        ]
        missing_text = None
        for field in required_text_fields:
            condition = F.col(field).isNull() | (F.trim(F.col(field)) == "")
            missing_text = condition if missing_text is None else (missing_text | condition)

        invalid_condition = (
            missing_text
            | F.col("Quantity Sold").isNull()
            | (F.col("Quantity Sold") <= 0)
            | F.col("Unit Price").isNull()
            | (F.col("Unit Price") <= 0)
            | F.col("Transaction Date").isNull()
        )
        invalid_rows = sales.filter(invalid_condition)

        print("\n=== Missing or invalid rows ===")
        print(f"Invalid row count: {invalid_rows.count()}")
        invalid_rows.show(truncate=False)

        valid_sales = (
            sales
            .filter(~invalid_condition)
            .withColumn(
                "Total Sales Amount",
                F.round(F.col("Quantity Sold") * F.col("Unit Price"), 2),
            )
        )

        print("\n=== Sales amount for each transaction ===")
        valid_sales.select(
            "Transaction ID", "Product Name", "Quantity Sold", "Unit Price",
            "Total Sales Amount"
        ).orderBy("Transaction ID").show(100, truncate=False)

        print("\n=== RDD and DataFrame comparison example ===")
        rdd_quantity_by_category = (
            valid_sales.select("Category", "Quantity Sold")
            .rdd
            .map(lambda row: (row["Category"], row["Quantity Sold"]))
            .reduceByKey(lambda left, right: left + right)
            .sortByKey()
            .collect()
        )
        print("RDD result (category, quantity sold):")
        for result in rdd_quantity_by_category:
            print(result)
        print("DataFrame result (same calculation):")
        (
            valid_sales.groupBy("Category")
            .agg(F.sum("Quantity Sold").alias("Quantity Sold"))
            .orderBy("Category")
            .show(truncate=False)
        )

        print("\n=== Revenue by product category ===")
        category_revenue = (
            valid_sales.groupBy("Category")
            .agg(F.round(F.sum("Total Sales Amount"), 2).alias("Revenue"))
            .orderBy(F.desc("Revenue"))
        )
        category_revenue.show(truncate=False)

        print("\n=== Five best-selling products (by total quantity sold) ===")
        top_products = (
            valid_sales.groupBy("Product Name")
            .agg(F.sum("Quantity Sold").alias("Quantity Sold"))
            .orderBy(F.desc("Quantity Sold"), F.asc("Product Name"))
            .limit(5)
        )
        top_products.show(truncate=False)

        print("\n=== Revenue by store location ===")
        location_revenue = (
            valid_sales.groupBy("Store Location")
            .agg(F.round(F.sum("Total Sales Amount"), 2).alias("Revenue"))
            .orderBy(F.desc("Revenue"))
        )
        location_revenue.show(truncate=False)

        print("\n=== Transactions above ₹10,000 ===")
        high_value_transactions = valid_sales.filter(
            F.col("Total Sales Amount") > 10000
        )
        high_value_transactions.select(
            "Transaction ID", "Product Name", "Total Sales Amount"
        ).orderBy(F.desc("Total Sales Amount")).show(100, truncate=False)

        print("\n=== Extended DataFrame plan for category revenue ===")
        category_revenue.explain(mode="extended")

        print("\nOpen Spark UI at http://localhost:4040 while the application is running to inspect jobs, stages, and the execution DAG.")
        if "--hold-ui" in sys.argv:
            input("\nSpark UI is being kept open. Capture your screenshots, then press Enter to finish. ")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
