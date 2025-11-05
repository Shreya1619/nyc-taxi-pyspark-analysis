# Learning Log - NYC Taxi Project

## Date: [05/11/2025]
- Created repository
- Planning phase begun

# Learning Log - NYC Taxi Project

## Date: [05/11/2025]
- Successfully loaded 2.96M rows of NYC taxi data
- Performed data quality checks and cleaning
- Engineered new features: trip_duration_minutes, hour_of_day, day_of_week, speed_mph
- Generated business insights: revenue by hour, popular routes

## Technical Learnings:
- PySpark DataFrame API for large-scale data processing
- Data quality validation techniques
- Feature engineering with timestamp data
- Business analysis using groupBy and aggregations

## Sample Insights Found:
- Peak revenue hours: 17
- Most popular route:
- +------------+------------+----------+
|PULocationID|DOLocationID|trip_count|
+------------+------------+----------+
|         237|         236|     21641|
+------------+------------+----------+

- Data quality issues resolved:Filtered out invalid trips (negative distance/fare, or negative duration) and Removed trips with zero duration.

## Code Snippet - Key Transformation:
```python
# Feature engineering example
df_transformed = df.withColumn(
    "trip_duration_minutes",
    round((unix_timestamp("tpep_dropoff_datetime") - unix_timestamp("tpep_pickup_datetime")) / 60, 2)
)
```
