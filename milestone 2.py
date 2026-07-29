# Databricks notebook source
# MAGIC %sh
# MAGIC # Step 1: Download and extract from Kaggle to /tmp
# MAGIC wget -O /tmp/recipes.zip "https://www.kaggle.com/api/v1/datasets/download/irkaal/foodcom-recipes-and-reviews"
# MAGIC unzip -o /tmp/recipes.zip recipes.csv -d /tmp/
# MAGIC
# MAGIC # Step 2: Copy to your Unity Catalog Volume
# MAGIC cp /tmp/recipes.csv /Volumes/workspace/default/day5/recipes.csv

# COMMAND ----------

from pyspark.sql import SparkSession
from pyspark.sql.functions import col


# COMMAND ----------

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
    DoubleType,
    TimestampType
)

# COMMAND ----------

from pyspark.sql.functions import (
    col,
    lit,
    when,
    count
)

# COMMAND ----------


file_path = "/Volumes/workspace/default/day5/recipes.csv"

print("="*60)
print("STEP 1 : FILE PATH")
print("="*60)
print(file_path)

# COMMAND ----------


recipes_df = (
    spark.read
         .option("header", True)
         .option("inferSchema", True)
         .option("multiLine", True)
         .option("mode", "PERMISSIVE")
         .csv(file_path)
)

recipes_df.show()
print("\nDataset Loaded Successfully.")

# COMMAND ----------

print("\n" + "="*60)
print("DATASET INFORMATION")
print("="*60)

print("Total Rows :", recipes_df.count())
print("Total Columns :", len(recipes_df.columns))

# COMMAND ----------

print("\nColumn Names")

for i, column in enumerate(recipes_df.columns, start=1):
    print(i, column)

# COMMAND ----------

print("\nSchema")
recipes_df.printSchema()

# COMMAND ----------

print("\nFirst Five Records")

recipes_df.show(5, truncate=False)

# COMMAND ----------

corrupt_schema = StructType([
    StructField("RecipeId", StringType(), True),
    StructField("Name", StringType(), True),
    StructField("AuthorId", StringType(), True),
    StructField("AuthorName", StringType(), True),
    StructField("CookTime", StringType(), True),
    StructField("PrepTime", StringType(), True),
    StructField("TotalTime", StringType(), True),
    StructField("DatePublished", StringType(), True),
    StructField("Description", StringType(), True),
    StructField("Images", StringType(), True),
    StructField("RecipeCategory", StringType(), True),
    StructField("Keywords", StringType(), True),
    StructField("RecipeIngredientQuantities", StringType(), True),
    StructField("RecipeIngredientParts", StringType(), True),
    StructField("AggregatedRating", StringType(), True),
    StructField("ReviewCount", StringType(), True),
    StructField("Calories", StringType(), True),
    StructField("FatContent", StringType(), True),
    StructField("SaturatedFatContent", StringType(), True),
    StructField("CholesterolContent", StringType(), True),
    StructField("SodiumContent", StringType(), True),
    StructField("CarbohydrateContent", StringType(), True),
    StructField("FiberContent", StringType(), True),
    StructField("SugarContent", StringType(), True),
    StructField("ProteinContent", StringType(), True),
    StructField("RecipeServings", StringType(), True),
    StructField("RecipeYield", StringType(), True),
    StructField("RecipeInstructions", StringType(), True),
    StructField("_corrupt_record", StringType(), True)
])

# COMMAND ----------

corrupt_df = (
    spark.read
         .option("header", True)
         .option("mode", "PERMISSIVE")
         .option("multiLine", True)
         .option("columnNameOfCorruptRecord","_corrupt_record")
         .schema(corrupt_schema)
         .csv(file_path)
)

corrupt_df.show()

# COMMAND ----------


bad_records = corrupt_df.filter(col("_corrupt_record").isNotNull())

print("\nCorrupted Records :", bad_records.count())

# COMMAND ----------

bad_records.show()

# COMMAND ----------

recipe_schema = StructType([
    StructField("RecipeId", LongType(), True),
    StructField("Name", StringType(), True),
    StructField("AuthorId", LongType(), True),
    StructField("AuthorName", StringType(), True),
    StructField("CookTime", StringType(), True),
    StructField("PrepTime", StringType(), True),
    StructField("TotalTime", StringType(), True),
    StructField("DatePublished", TimestampType(), True),
    StructField("Description", StringType(), True),
    StructField("Images", StringType(), True),
    StructField("RecipeCategory", StringType(), True),
    StructField("Keywords", StringType(), True),
    StructField("RecipeIngredientQuantities", StringType(), True),
    StructField("RecipeIngredientParts", StringType(), True),
    StructField("AggregatedRating", DoubleType(), True),
    StructField("ReviewCount", LongType(), True),
    StructField("Calories", DoubleType(), True),
    StructField("FatContent", DoubleType(), True),
    StructField("SaturatedFatContent", DoubleType(), True),
    StructField("CholesterolContent", DoubleType(), True),
    StructField("SodiumContent", DoubleType(), True),
    StructField("CarbohydrateContent", DoubleType(), True),
    StructField("FiberContent", DoubleType(), True),
    StructField("SugarContent", DoubleType(), True),
    StructField("ProteinContent", DoubleType(), True),
    StructField("RecipeServings", DoubleType(), True),
    StructField("RecipeYield", StringType(), True),
    StructField("RecipeInstructions", StringType(), True),
    StructField("_corrupt_record", StringType(), True)
])

# COMMAND ----------


recipes_final = (
    spark.read
         .option("header", True)
         .option("mode", "PERMISSIVE")
         .option("multiLine", True)
         .option("columnNameOfCorruptRecord","_corrupt_record")
         .schema(recipe_schema)
         .csv(file_path)
)

recipes_final.show()

# COMMAND ----------


print("\nFinal Schema")

recipes_final.printSchema()

# COMMAND ----------


print("\n" + "="*60)
print("FINAL SUMMARY")
print("="*60)

print("Rows :", recipes_final.count())
print("Columns :", len(recipes_final.columns))
print("Corrupted Records :", bad_records.count())
print("Status : Dataset Loaded Successfully")

# COMMAND ----------

print("="*60)
print("DATA TRANSFORMATIONS")
print("="*60)

# Alias
recipes_final.select(
    col("RecipeId").alias("Recipe_ID"),
    col("Name").alias("Recipe_Name")
).show(5)

# COMMAND ----------

# Filter
recipes_final.filter(col("Calories") > 300).show(5)

# COMMAND ----------

# Literal
recipes_final = recipes_final.withColumn(
    "Dataset_Name",
    lit("Food Recipes")
)

recipes_final.show()

# COMMAND ----------

recipes_final.select("Dataset_Name").show()

# COMMAND ----------

recipes_final = recipes_final.withColumn(
    "Calorie_Level",
    when(col("Calories") >= 300, "High")
    .otherwise("Low")
)

recipes_final.show()

# COMMAND ----------

recipes_final.select("Calorie_Level").show()

# COMMAND ----------

# Rename Column
recipes_final = recipes_final.withColumnRenamed(
    "RecipeYield",
    "Yield"
)

recipes_final.show()

# COMMAND ----------

# Cast
recipes_final = recipes_final.withColumn(
    "ReviewCount",
    col("ReviewCount").cast("int")
)

# COMMAND ----------

# Drop Column
recipes_final = recipes_final.drop("Images")
recipes_final.show()

print("Transformations Completed")

# COMMAND ----------

print("="*60)
print("NULL VALUE COUNT")
print("="*60)

null_values = recipes_final.select([
    count(
        when(col(c).isNull(), c)
    ).alias(c)
    for c in recipes_final.columns
])

display(null_values)



# COMMAND ----------

recipes_final = recipes_final.fillna({
    "Calories":0,
    "AggregatedRating":0,
    "ReviewCount":0,
    "RecipeCategory":"Unknown",
    "Yield":"Not Available"
})

print("Null Values Handled")

# COMMAND ----------

before = recipes_final.count()

recipes_final = recipes_final.dropDuplicates()

after = recipes_final.count()

print("Rows Before :", before)
print("Rows After :", after)
print("Duplicates Removed :", before-after)

# COMMAND ----------

output_path = "/Volumes/workspace/default/day5/processed_recipes"

recipes_final.write \
.mode("overwrite") \
.parquet(output_path)

print("="*60)
print("PROJECT COMPLETED SUCCESSFULLY")
print("="*60)
print("Processed data saved to:")
print(output_path)