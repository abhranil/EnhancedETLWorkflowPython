from pyspark.sql.functions import col

from pyspark.sql import SparkSession # pyright: ignore[reportMissingImports]
from pyspark.sql import functions as F # type: ignore
def get_spark_session():
    spark = (
        SparkSession.builder.appName("DataTransformationToBigQuery")
        .getOrCreate()
    )
    return spark

output_dir = "/Volumes/workspace/raw_data/project3_raw_data/converted/"

csv_path = "/Volumes/workspace/raw_data/project3_raw_data/"
csv_df = spark.read.format("csv").option("header", "true").load(f"{csv_path}/*.csv")
csv_converted = csv_df.withColumn("height_m", col("height").cast("double") * 0.0254)
csv_converted = csv_converted.withColumn("weight_kg", col("weight").cast("double") * 0.453592)
csv_selected = csv_converted.select("name", "height_m", "weight_kg")

json_path = "/Volumes/workspace/raw_data/project3_raw_data/"
json_df = spark.read.format("json").load(f"{json_path}/*.json")
json_converted = json_df.withColumn("height_m", col("height").cast("double") * 0.0254)
json_converted = json_converted.withColumn("weight_kg", col("weight").cast("double") * 0.453592)
json_selected = json_converted.select("name", "height_m", "weight_kg")

xml_path = "/Volumes/workspace/raw_data/project3_raw_data/"
xml_df = spark.read.format("xml").option("rowTag", "person").load(f"{xml_path}/*.xml")
xml_converted = xml_df.withColumn("height_m", col("height").cast("double") * 0.0254)
xml_converted = xml_converted.withColumn("weight_kg", col("weight").cast("double") * 0.453592)
xml_selected = xml_converted.select("name", "height_m", "weight_kg")

all_data = csv_selected.unionByName(json_selected).unionByName(xml_selected)
all_data.show()

all_data.write.mode("overwrite").option("header", "true").csv(f"{output_dir}project3_all_converted.csv")

# print("All converted data saved in a single CSV file in the 'converted' subfolder.")