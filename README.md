# Food ETL Pipeline using Databricks

## Project Overview
This project demonstrates an ETL (Extract, Transform, Load) pipeline using Apache Spark (PySpark) on Databricks. The Food.com Recipes dataset was downloaded from Kaggle, cleaned, transformed, and stored in Parquet format for efficient data processing.

---

## Dataset Information

**Dataset Name:** Food.com Recipes and Reviews

**Source:** https://www.kaggle.com/datasets/irkaal/foodcom-recipes-and-reviews

**Description:**
The dataset contains recipe details such as recipe name, author, cooking time, ingredients, nutritional values, ratings, review counts, and cooking instructions.

---

## Technologies Used

- Python
- PySpark
- Apache Spark
- Databricks
- Kaggle Dataset
- GitHub

---

## ETL Process

### 1. Dataset Acquisition
- Downloaded the Food.com Recipes dataset from Kaggle.

### 2. Data Upload
- Uploaded the dataset to Databricks Unity Catalog Volume.

### 3. Reading the Dataset
- Loaded the CSV file using PySpark.
- Used **PERMISSIVE** mode to detect corrupted records.
- Enabled **Header**, **InferSchema**, and **MultiLine** options.

### 4. Data Exploration
Performed the following:
- Printed all column names.
- Counted the total number of rows.
- Displayed the schema.
- Counted the total number of columns.
- Displayed sample records.

### 5. Corrupted Record Detection
- Checked for corrupted records using the `_corrupt_record` column.
- No corrupted records were found in the dataset.

### 6. Schema Validation
- Created a custom schema using `StructType` and `StructField`.
- Reloaded the dataset with the custom schema to ensure correct data types.

### 7. Data Transformations
The following transformations were performed:

- Used **Alias** to rename selected columns.
- Filtered recipes based on calorie values.
- Added a constant column using `lit()`.
- Added new calculated columns using `withColumn()`.
- Renamed columns using `withColumnRenamed()`.
- Cast data types using `cast()`.
- Removed unnecessary columns using `drop()`.

### 8. Null Value Handling
- Identified null values in all columns.
- Filled or removed null values where appropriate.

### 9. Duplicate Removal
- Checked for duplicate records.
- Removed duplicate rows using `dropDuplicates()`.

### 10. Writing Processed Data
- Saved the final transformed dataset in **Parquet** format using **overwrite** mode.

---

## Screenshots Included

- Dataset Loaded
- Row Count
- Column Names
- Schema
- Corrupted Records
- Data Transformations
- Null Value Handling
- Duplicate Removal
- Final Output
- Parquet Output

---

## Challenges Faced

- Handling multiline fields in the CSV file.
- Defining the correct schema for different data types.
- Detecting corrupted records using PERMISSIVE mode.
- Managing null values and duplicate records.

---

## Conclusion

This project successfully demonstrates a complete ETL pipeline using PySpark in Databricks. The dataset was extracted, validated, transformed, cleaned, and stored in Parquet format, following industry-standard data engineering practices.

---

## Author

**Name:** Shravya

**Course:** ETL Databricks Data Pipeline – Final Project
