# Import necessary libraries
from pyspark.sql import SparkSession, Window
from pyspark.sql.functions import col, to_date, sum, max, lit, coalesce, row_number

# --- Configuration ---
HDFS_INPUT_PATH = "hdfs:///project/covid/raw/owid-covid-data.csv"
MONGO_URI = "mongodb://127.0.0.1:27017/covid_db"

# --- Main ETL Logic ---
def process_covid_data(spark):
    print("Starting COVID-19 ETL process...")
    df = spark.read.csv(HDFS_INPUT_PATH, header=True, inferSchema=True)
    print(f"Successfully read {df.count()} rows from HDFS.")

    # 2. CLEAN AND TRANSFORM DATA
    columns_to_keep = [
        "iso_code", "continent", "location", "date",
        "total_cases", "new_cases", "total_deaths", "new_deaths",
        "total_vaccinations", "people_vaccinated", "people_fully_vaccinated", "population"
    ]
    df_selected = df.select(*columns_to_keep)

    df_cleaned = df_selected \
        .withColumn("date", to_date(col("date"), "yyyy-MM-dd")) \
        .withColumn("new_cases", coalesce(col("new_cases"), lit(0))) \
        .withColumn("new_deaths", coalesce(col("new_deaths"), lit(0))) \
        .withColumn("people_fully_vaccinated", coalesce(col("people_fully_vaccinated"), lit(0))) \
        .filter(col("continent").isNotNull())

    print("Data cleaning and transformation complete.")

    # 3. CREATE AGGREGATIONS FOR DASHBOARD
    # AGGREGATION 1: Global Daily Summary
    global_daily_summary = df_cleaned.groupBy("date").agg(
        sum("new_cases").alias("global_new_cases"),
        sum("new_deaths").alias("global_new_deaths")
    ).orderBy("date")
    print("Created 'global_daily_summary' aggregation.")

    # AGGREGATION 2: Country Time Series
    country_timeseries = df_cleaned.select(
        "iso_code", "location", "date", "new_cases", "new_deaths", "people_fully_vaccinated", "population"
    ).orderBy("location", "date")
    print("Created 'country_timeseries' aggregation.")

    # AGGREGATION 3: Latest Metrics Per Country
    window_spec = Window.partitionBy("location").orderBy(col("date").desc())
    latest_metrics = df_cleaned.withColumn("rank", row_number().over(window_spec)) \
        .filter(col("rank") == 1) \
        .select("iso_code", "location", "total_cases", "total_deaths", "people_fully_vaccinated", "population")
    print("Created 'latest_country_metrics' aggregation.")

    # 4. WRITE AGGREGATIONS TO MONGODB
    def write_to_mongo(df, collection_name):
        df.write.format("mongo") \
          .mode("overwrite") \
          .option("uri", MONGO_URI) \
          .option("collection", collection_name) \
          .save()
        print(f"Successfully wrote data to MongoDB collection: {collection_name}")

    write_to_mongo(global_daily_summary, "global_daily_summary")
    write_to_mongo(country_timeseries, "country_timeseries")
    write_to_mongo(latest_metrics, "latest_country_metrics")
    print("ETL process finished successfully.")

if __name__ == "__main__":
    spark = SparkSession.builder \
        .appName("Covid19ETL") \
        .config("spark.mongodb.output.uri", MONGO_URI) \
        .config('spark.jars.packages', 'org.mongodb.spark:mongo-spark-connector_2.12:3.0.1') \
        .getOrCreate()
    process_covid_data(spark)
    spark.stop()
