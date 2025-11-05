# Databricks notebook source
# Read the Parquet file
df = spark.read.parquet("/Volumes/workspace/default/data_nyc/yellow_tripdata_2024-01.parquet")

# Display schema and sample data
df.printSchema()
print(f"Number of rows: {df.count()}")
display(df.limit(10))

# COMMAND ----------

# Data Quality Checks
print("=== DATA QUALITY CHECKS ===")

# Check for nulls in critical columns
critical_columns = ['tpep_pickup_datetime', 'tpep_dropoff_datetime', 'passenger_count', 'trip_distance']
for col in critical_columns:
    null_count = df.filter(df[col].isNull()).count()
    print(f"Null values in {col}: {null_count}")

# Check for invalid trips (negative distance, negative fare, pickup after dropoff)
invalid_trips = df.filter(
    (df.trip_distance <= 0) | 
    (df.fare_amount <= 0) |
    (df.tpep_pickup_datetime > df.tpep_dropoff_datetime)
).count()
print(f"Invalid trips found: {invalid_trips}")

# Basic statistics
print("\n=== BASIC STATISTICS ===")
df.describe('trip_distance', 'fare_amount', 'passenger_count').show()

# COMMAND ----------

# Feature Engineering
from pyspark.sql.functions import *

# Create new features
df_transformed = df.filter(
    (df.trip_distance > 0) & 
    (df.fare_amount > 0) &
    (df.tpep_pickup_datetime <= df.tpep_dropoff_datetime)
).withColumn(
    "trip_duration_minutes",
    round((unix_timestamp("tpep_dropoff_datetime") - unix_timestamp("tpep_pickup_datetime")) / 60, 2)
).withColumn(
    "hour_of_day", 
    hour("tpep_pickup_datetime")
).withColumn(
    "day_of_week",
    date_format("tpep_pickup_datetime", "EEEE")
).withColumn(
    "speed_mph",
    round(df.trip_distance / ((unix_timestamp("tpep_dropoff_datetime") - unix_timestamp("tpep_pickup_datetime")) / 3600), 2)
).filter(
    col("trip_duration_minutes") > 0  # Remove instant trips
)

print("Transformed data sample:")
display(df_transformed.limit(10))

# COMMAND ----------

# Business Analysis
print("=== BUSINESS INSIGHTS ===")

# Revenue by hour of day
print("Revenue by Hour of Day:")
revenue_by_hour = df_transformed.groupBy("hour_of_day").agg(
    round(sum("total_amount"), 2).alias("total_revenue"),
    count("*").alias("trip_count"),
    round(avg("total_amount"), 2).alias("avg_revenue_per_trip")
).orderBy("hour_of_day")
revenue_by_hour.show(24)

# Popular routes
print("\nTop 10 Popular Routes:")
popular_routes = df_transformed.groupBy("PULocationID", "DOLocationID").agg(
    count("*").alias("trip_count")
).orderBy(desc("trip_count"))
popular_routes.show(10)