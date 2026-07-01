from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_date, hour, unix_timestamp, round, count, sum, avg, desc

spark = SparkSession.builder.appName("NYC Taxi EMR ETL").getOrCreate()

input_path = "s3://sandeep-nyc-taxi-project/nyc-taxi/raw/"
output_path = "s3://sandeep-nyc-taxi-project/nyc-taxi/processed/"

df = spark.read.parquet(input_path)

clean_df = (
    df.dropDuplicates()
      .filter(col("fare_amount") > 0)
      .filter(col("trip_distance") > 0)
      .filter(col("passenger_count") > 0)
      .withColumn("pickup_date", to_date(col("tpep_pickup_datetime")))
      .withColumn("pickup_hour", hour(col("tpep_pickup_datetime")))
      .withColumn(
          "trip_duration_minutes",
          round(
              (unix_timestamp(col("tpep_dropoff_datetime")) -
               unix_timestamp(col("tpep_pickup_datetime"))) / 60,
              2
          )
      )
      .filter(col("trip_duration_minutes") > 0)
)

daily_revenue = (
    clean_df.groupBy("pickup_date")
    .agg(
        count("*").alias("total_trips"),
        round(sum("total_amount"), 2).alias("total_revenue"),
        round(avg("total_amount"), 2).alias("avg_trip_amount"),
        round(avg("trip_distance"), 2).alias("avg_trip_distance")
    )
)

payment_summary = (
    clean_df.groupBy("payment_type")
    .agg(
        count("*").alias("total_trips"),
        round(sum("total_amount"), 2).alias("total_revenue")
    )
)

location_summary = (
    clean_df.groupBy("PULocationID")
    .agg(
        count("*").alias("total_pickups"),
        round(sum("total_amount"), 2).alias("total_revenue")
    )
)

revenue_report = (
    clean_df.groupBy("payment_type")
      .agg(
          round(F.sum("total_amount"), 2).alias("total_revenue"),
          count("*").alias("total_trips"),
          round(F.avg("total_amount"), 2).alias("avg_trip_amount")
      )
      .orderBy(F.desc("total_revenue"))
)

revenue_report.show(truncate=False)


clean_df.write.mode("overwrite").parquet(output_path + "clean_trips/")
daily_revenue.write.mode("overwrite").parquet(output_path + "daily_revenue/")
payment_summary.write.mode("overwrite").parquet(output_path + "payment_summary/")
location_summary.write.mode("overwrite").parquet(output_path + "location_summary/")
revenue_report.write.mode("overwrite").parquet(output_path + "revenue_report/")

spark.stop()
