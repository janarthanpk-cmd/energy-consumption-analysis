from pyspark.sql import SparkSession
from pyspark.sql.functions import hour, sum, col

# Create Spark session
spark = SparkSession.builder.appName("Energy Analysis").getOrCreate()

# Load dataset
df = spark.read.csv("energy_data.csv", header=True, inferSchema=True)

# Convert column to numeric
df = df.withColumn("energy_consumption", col("energy_consumption").cast("double"))

# Extract hour
df = df.withColumn("hour", hour("timestamp"))

print("Peak Consumption Hours:")
df.groupBy("hour") \
  .agg(sum("energy_consumption").alias("total_usage")) \
  .orderBy("total_usage", ascending=False).show()

print("Household Usage:")
df.groupBy("household_id") \
  .agg(sum("energy_consumption").alias("total_usage")) \
  .orderBy("total_usage", ascending=False).show()