# Assignment 2: Sales Data Processing with Spark DataFrames

**Student name:** Rajsav  
**Roll number:** DL.AI.U4AID24129

## What this project does

The CSV contains sample retail transactions for several products and store locations. The PySpark program loads the file into a DataFrame, checks for missing or invalid values, and then calculates transaction totals, revenue by category and location, and the five products with the highest quantity sold. It also lists transactions above ₹10,000.

The assignment allows us to create a CSV dataset. This project uses clearly labelled sample data because a public dataset with all the required fields (including store location and product category) was not available in a suitable format. Three rows contain deliberate data quality issues so the validation step has something to identify. The dataset is under 10 MB.

## Files

- `data/sales_transactions.csv` — sample transaction dataset.
- `src/sales_analysis.py` — PySpark implementation.

## Requirements and run command

Install Java, Python 3, and PySpark 3.5 or later. From this folder, run:

```bash
spark-submit src/sales_analysis.py
```

The program prints the schema, invalid rows, and results of each analysis. It also performs the same category quantity calculation with an RDD and a DataFrame so their outputs can be compared. Spark's web UI is available at `http://localhost:4040` while the application is running. To keep the application open for screenshots, run:

```bash
spark-submit src/sales_analysis.py --hold-ui
```

Open the **SQL / DataFrame** and **Stages** pages to view the query plan and execution DAG. The code also prints an extended query plan with `explain`.

## How the analysis works

The program initially reads CSV columns as text so it can check malformed values before analysis. It converts quantity, unit price, and transaction date to the appropriate types. Rows with blank required fields, dates that cannot be parsed, or non-positive quantities and prices are reported and excluded from the calculations.

Sales amount is calculated as `Quantity Sold × Unit Price`. The top five products are ranked by total quantity sold; this is the measure of “best-selling” used here. Category and location revenue are calculated by grouping rows and summing sales amount.

## DataFrame and RDD comparison

An RDD stores records as JVM objects and gives the programmer lower-level control over transformations. A DataFrame stores data in named columns with a schema. Spark can inspect DataFrame operations and optimize their execution with Catalyst and its SQL execution engine. DataFrames are usually simpler for this kind of grouping, filtering, and aggregation; RDDs are useful when records need custom processing that does not fit structured operations.

## Lazy evaluation, query plan, and DAG

DataFrame operations such as `withColumn`, `filter`, `groupBy`, and `agg` build a plan. They are lazy until an action such as `show`, `count`, or `collect` asks for a result. Spark then analyzes and optimizes the plan, combines compatible operations, and schedules work as stages and tasks. A shuffle may be needed for grouped aggregations because rows with the same key must be brought together. `explain(mode="extended")` prints the parsed, analyzed, optimized, and physical plans.

## Submission notes

- Submit this folder separately as Assignment 2.
- The CSV is included and is less than 10 MB. If the form asks for a dataset link, upload `data/sales_transactions.csv` to Google Drive and use its share link. There is no original external download URL because this is sample data prepared for the assignment.
- If the form asks for a GitHub repository URL and requires a URL, upload the source files to a GitHub repository and paste that repository URL. The ZIP/Drive link belongs in the separate source ZIP field.
- Capture a screenshot of the Spark UI while the program is running if the submission form explicitly requests one.
