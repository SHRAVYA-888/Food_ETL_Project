# Databricks notebook source
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

# COMMAND ----------

from pyspark.sql.types import (
    StructType, 
    StructField, 
    StringType, 
    IntegerType
)

schema = StructType([
    StructField("url", StringType(), True),
    StructField("address", StringType(), True),
    StructField("name", StringType(), True),
    StructField("online_order", StringType(), True),
    StructField("book_table", StringType(), True),
    StructField("rate", StringType(), True),
    StructField("votes", IntegerType(), True),
    StructField("phone", StringType(), True),
    StructField("location", StringType(), True),
    StructField("rest_type", StringType(), True),
    StructField("dish_liked", StringType(), True),
    StructField("cuisines", StringType(), True),
    StructField("approx_cost(for two people)", StringType(), True),
    StructField("reviews_list", StringType(), True),
    StructField("menu_item", StringType(), True),
    StructField("listed_in(type)", StringType(), True),
    StructField("listed_in(city)", StringType(), True)
])

# COMMAND ----------

df = spark.read \
    .option("header", "true") \
    .option("multiLine", "true") \
    .option("escape", '"') \
    .schema(schema) \
    .csv("/Volumes/workspace/default/data2/zomato.csv")

# COMMAND ----------

df.printSchema()
df.show(5, truncate=False)

# COMMAND ----------

print("Rows:", df.count())
print("Columns:", len(df.columns))

# COMMAND ----------

from pyspark.sql.functions import col, count, when

df.select([
    count(when(col(c).isNull(), c)).alias(c)
    for c in df.columns
]).show()

# COMMAND ----------

df = df.dropna(subset=["name", "location", "cuisines", "rate"])

# COMMAND ----------

df.show()

# COMMAND ----------

df = df.dropDuplicates()

# COMMAND ----------

df.show()

# COMMAND ----------

for c in df.columns:
    df = df.withColumnRenamed(c, c.strip().lower().replace(" ", "_"))

# COMMAND ----------

print(df.columns)

# COMMAND ----------

from pyspark.sql.functions import regexp_extract, when, col

df = df.withColumn(
    "rate",
    regexp_extract("rate", r"\d+\.\d+", 0)
)

df = df.na.fill({"rate": "0"})
df = df.withColumn("rate", 
    when(col("rate") != "", col("rate").cast("double"))
    .otherwise(None)
)

# COMMAND ----------

from pyspark.sql.functions import regexp_replace, when, col

df = df.withColumn(
    "approx_cost(for_two_people)",
    when(regexp_replace("approx_cost(for_two_people)", ",", "") != "", 
         regexp_replace("approx_cost(for_two_people)", ",", "").cast("double"))
    .otherwise(None)
)

# COMMAND ----------

df.printSchema()

# COMMAND ----------

df.show(5)

# COMMAND ----------

df = df.dropna(subset=["name", "location", "cuisines", "rate"])

# COMMAND ----------

df = df.dropDuplicates()

# COMMAND ----------

for c in df.columns:
    df = df.withColumnRenamed(c, c.strip().lower().replace(" ", "_"))

# COMMAND ----------

print(df.columns)

# COMMAND ----------

df.printSchema()

# COMMAND ----------

df.show(5, truncate=False)


# COMMAND ----------

df = df.dropna(subset=["name", "location", "cuisines", "rate"])

# COMMAND ----------

df = df.dropDuplicates()

# COMMAND ----------

for c in df.columns:
    df = df.withColumnRenamed(c, c.strip().lower().replace(" ", "_"))

# COMMAND ----------

from pyspark.sql.functions import monotonically_increasing_id

locations = df.select("location").distinct()

locations = locations.withColumn(
    "location_id",
    monotonically_increasing_id()
)

locations.show(5)

# COMMAND ----------

cuisines = df.select("cuisines").distinct()

cuisines = cuisines.withColumn(
    "cuisine_id",
    monotonically_increasing_id()
)

cuisines.show(5)

# COMMAND ----------

ratings = df.select("rate", "votes").distinct()

ratings = ratings.withColumn(
    "rating_id",
    monotonically_increasing_id()
)

ratings.show(5)

# COMMAND ----------

restaurants = df.select(
    "name",
    "location",
    "cuisines",
    "rate",
    "votes",
    "approx_cost(for_two_people)",
    "listed_in(type)"
)

restaurants.show(5)

# COMMAND ----------

restaurants = restaurants.join(locations, on="location", how="left")



# COMMAND ----------

restaurants = restaurants.join(cuisines, on="cuisines", how="left")

# COMMAND ----------

restaurants = restaurants.join(ratings, on=["rate", "votes"], how="left")

# COMMAND ----------

restaurants = restaurants.select(
    "name",
    "location_id",
    "cuisine_id",
    "rating_id",
    "approx_cost(for_two_people)",
    "listed_in(type)"
)

restaurants.show(5)

# COMMAND ----------

restaurants.createOrReplaceTempView("restaurants")
locations.createOrReplaceTempView("locations")
cuisines.createOrReplaceTempView("cuisines")
ratings.createOrReplaceTempView("ratings")

# COMMAND ----------

locations = locations.select(
    "location_id",
    col("location").alias("location_name")
)

# COMMAND ----------

cuisines = cuisines.select(
    "cuisine_id",
    col("cuisines").alias("cuisine_name")
)

# COMMAND ----------

ratings = ratings.select(
    "rating_id",
    col("rate").alias("rating_value"),
    "votes"
)

# COMMAND ----------

from pyspark.sql.functions import monotonically_increasing_id

restaurants = restaurants.withColumn(
    "restaurant_id",
    monotonically_increasing_id()
)

# COMMAND ----------

restaurants = restaurants.select(
    "restaurant_id",
    "name",
    "location_id",
    "cuisine_id",
    "rating_id",
    "approx_cost(for_two_people)",
    "listed_in(type)"
)

# COMMAND ----------

restaurants.createOrReplaceTempView("restaurants")


# COMMAND ----------

locations.createOrReplaceTempView("locations")

# COMMAND ----------

cuisines.createOrReplaceTempView("cuisines")

# COMMAND ----------

spark.sql("SHOW TABLES").show()

# COMMAND ----------

spark.sql("""
SELECT r.name,
       l.location_name
FROM restaurants r
JOIN locations l
ON r.location_id = l.location_id
""").show()

# COMMAND ----------

spark.sql("""
SELECT r.name,
       l.location_name
FROM restaurants r
JOIN locations l
ON r.location_id = l.location_id
""").show()

# COMMAND ----------

spark.sql("""
SELECT r.name,
       ra.rate
FROM restaurants r
JOIN ratings ra
ON r.rating_id = ra.rating_id
ORDER BY ra.rate DESC
LIMIT 10
""").show()

# COMMAND ----------

spark.sql("""
SELECT l.location_name,
       COUNT(*) AS total_restaurants
FROM restaurants r
JOIN locations l
ON r.location_id = l.location_id
GROUP BY l.location_name
""").show()

# COMMAND ----------

spark.sql("""
SELECT c.cuisine_name,
       AVG(ra.rate) AS average_rating
FROM restaurants r
JOIN cuisines c
ON r.cuisine_id = c.cuisine_id
JOIN ratings ra
ON r.rating_id = ra.rating_id
GROUP BY c.cuisine_name
ORDER BY average_rating DESC
""").show()

# COMMAND ----------

spark.sql("""
SELECT name,
       `approx_cost(for_two_people)`
FROM restaurants
WHERE `approx_cost(for_two_people)` > (
    SELECT AVG(`approx_cost(for_two_people)`)
    FROM restaurants
)
""").show()

# COMMAND ----------

df.show()

# COMMAND ----------

spark.sql("""
SELECT l.location_name,
       SUM(ra.votes) AS total_votes
FROM restaurants r
JOIN locations l
ON r.location_id = l.location_id
JOIN ratings ra
ON r.rating_id = ra.rating_id
GROUP BY l.location_name
""")

# COMMAND ----------

spark.sql("""
SELECT l.location_name,
       c.cuisine_name,
       COUNT(*) AS total_restaurants
FROM restaurants r
JOIN locations l
ON r.location_id = l.location_id
JOIN cuisines c
ON r.cuisine_id = c.cuisine_id
GROUP BY l.location_name, c.cuisine_name
ORDER BY l.location_name, total_restaurants DESC
""").show()

# COMMAND ----------

spark.sql("""
SELECT l.location_name,
       c.cuisine_name,
       COUNT(*) AS total_restaurants
FROM restaurants r
JOIN locations l
ON r.location_id = l.location_id
JOIN cuisines c
ON r.cuisine_id = c.cuisine_id
GROUP BY l.location_name, c.cuisine_name
ORDER BY l.location_name, total_restaurants DESC
""").show()

# COMMAND ----------

spark.sql("""
SELECT r.name,
       ra.rate,
       ra.votes
FROM restaurants r
JOIN ratings ra
ON r.rating_id = ra.rating_id
WHERE ra.rate > 4
AND ra.votes > 500
""").show()

# COMMAND ----------

spark.sql("""
SELECT c.cuisine_name,
       AVG(r.`approx_cost(for_two_people)`) AS average_cost
FROM restaurants r
JOIN cuisines c
ON r.cuisine_id = c.cuisine_id
GROUP BY c.cuisine_name
""").show()

# COMMAND ----------

spark.sql("""
SELECT l.location_name,
       COUNT(*) AS total_restaurants
FROM restaurants r
JOIN locations l
ON r.location_id = l.location_id
GROUP BY l.location_name
HAVING COUNT(*) > 20
""").show()