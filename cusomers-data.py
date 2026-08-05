# GitHub-ready version
# Replace placeholders before running.

# Generated from: cusomers-cleaned-data.ipynb
# Converted at: 2026-08-05T04:50:16.932Z
# Next step (optional): refactor into modules & generate tests with RunCell
# Quick start: pip install runcell

storage_account = "<STORAGE_ACCOUNT_NAME>"
storage_key = "<STORAGE_ACCOUNT_KEY>"

storage_options = {
    f"fs.azure.account.key.{storage_account}.dfs.core.windows.net": storage_key
}

bronze_path = f"abfss://bronze@{storage_account}.dfs.core.windows.net/customer/"

bronze_df = spark.read.format("parquet").options(**storage_options).load(bronze_path)
bronze_df.show()

from pyspark.sql import functions as F

silver_df = (
    bronze_df
    .withColumn("email", F.lower(F.trim(F.col("email"))))          # normalize FIRST, before deduping
    .dropDuplicates(["email"])                                      # now dedupe on the cleaned email
    .filter(F.col("name").isNotNull())                              # drop rows with no name
    .withColumn("phone", F.when(F.col("phone") == "", None)
                          .otherwise(F.col("phone")))                # blank phone -> null
    .withColumn("signup_date", F.to_date("signup_date"))            # proper date type
    .withColumn("_processed_at", F.current_timestamp())             # audit column
)

silver_df.orderBy("customer_id").show(n=20, truncate=False)

removed_df = bronze_df.join(
    silver_df.select("customer_id"),
    on="customer_id",
    how="left_anti"
)

print(f"Removed rows: {removed_df.count()}")
removed_df.orderBy("customer_id").show(truncate=False)

before_count = bronze_df.count()
after_count = silver_df.count()
removed_count = before_count - after_count

print(f"BEFORE (bronze - raw)     : {before_count} rows")
print(f"AFTER  (silver - cleaned) : {after_count} rows")
print(f"Removed during cleaning   : {removed_count} rows")

from pyspark.sql import functions as F

# Customers per city
gold_customers_by_city = (
    silver_df
    .groupBy("city")
    .agg(F.count("*").alias("customer_count"))
    .orderBy(F.desc("customer_count"))
)
gold_customers_by_city.show(truncate=False)

# Signups per month
gold_signups_by_month = (
    silver_df
    .withColumn("signup_month", F.date_format("signup_date", "yyyy-MM"))
    .groupBy("signup_month")
    .agg(F.count("*").alias("new_customers"))
    .orderBy("signup_month")
)
gold_signups_by_month.show(truncate=False)

gold_base = f"abfss://gold@{storage_account}.dfs.core.windows.net/"

gold_customers_by_city.write.format("delta").mode("overwrite").options(**storage_options) \
    .save(gold_base + "customers_by_city/")

gold_signups_by_month.write.format("delta").mode("overwrite").options(**storage_options) \
    .save(gold_base + "signups_by_month/")

spark.sql("CREATE DATABASE IF NOT EXISTS gold")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS gold.customers_by_city
USING DELTA
LOCATION '{gold_base}customers_by_city/'
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS gold.signups_by_month
USING DELTA
LOCATION '{gold_base}signups_by_month/'
""")

%sql
SELECT * FROM gold.customers_by_city;

%sql
SELECT * FROM gold.signups_by_month;

# - > Display **city wise customer names**


silver_path = f"abfss://silver@{storage_account}.dfs.core.windows.net/customer/"
silver_df.write.format("delta").mode("overwrite").options(**storage_options).save(silver_path)

spark.sql("CREATE DATABASE IF NOT EXISTS silver")
spark.sql(f"""
CREATE TABLE IF NOT EXISTS silver.customer
USING DELTA
LOCATION '{silver_path}'
""")

%sql
SHOW TABLES IN silver;

%sql
SELECT city, collect_list(name) AS customer_names
FROM silver.customer
GROUP BY city
ORDER BY city;