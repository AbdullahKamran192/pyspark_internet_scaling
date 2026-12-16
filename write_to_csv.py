from pyspark.sql import *

spark = SparkSession \
    .builder \
    .appName("Python Spark SQL basic example") \
    .config("spark.some.config.option", "some-value") \
    .getOrCreate()


data = [(1, 'Maheer'),(2, 'Wafa')]
schema = ['id', 'name']

df = spark.createDataFrame(data=data, schema=schema)

output_path = "file:///home/user/Desktop/pyspark/output"

df.coalesce(1).write.csv(output_path, header=True, mode="overwrite")

print("WRITE SUCCESSFUL")