from pyspark.sql import SparkSession # pyright: ignore[reportMissingImports]
from pyspark.sql import functions as F # type: ignore
def get_spark_session():
    spark = (
        SparkSession.builder.appName("DataTransformationToBigQuery")
        .getOrCreate()
    )
    return spark


json_path = "/Volumes/workspace/raw_data/project3_raw_data/"
json_df = spark.read.format("xml").option("rowTag", "person").load(f"{xml_path}/*.json")
display(json_df)

csv_path = "/Volumes/workspace/raw_data/project3_raw_data/"
csv_df = spark.read.format("csv").option("header", "true").load(f"{csv_path}/*.csv")
display(csv_df)

xml_path = "/Volumes/workspace/raw_data/project3_raw_data/"
xml_df = spark.read.format("xml").option("rowTag", "person").load(f"{xml_path}/*.xml")
display(xml_df)