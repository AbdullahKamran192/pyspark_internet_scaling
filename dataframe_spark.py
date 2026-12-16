from pyspark.sql import SparkSession
import sys

spark = SparkSession \
    .builder \
    .appName("Python Spark SQL basic example") \
    .config("spark.some.config.option", "some-value") \
    .getOrCreate()

sc = spark.sparkContext

# From a list of dictionaries

# employees = [{"name": "John D.", "age": 30},
#   {"name": "Alice G.", "age": 25},
#   {"name": "Bob T.", "age": 35},
#   {"name": "Eve A.", "age": 28}]

# # Create a DataFrame containing the employees data
# df = spark.createDataFrame(employees)
# df.show()


# From a csv file

input_path = sys.argv[1]
output_path = sys.argv[2]

csv_df = spark.read.csv("hdfs://localhost:9000/spark_test/pp-2021.csv", header=True, inferSchema=True)

def parse_record(line):
    fields = [field.strip() for field in line.split(",")]

    if len(fields) < 4:
        return None

    transaction_id = fields[0]
    house_value = fields[1]

    try:
        house_value_int = int(house_value)
    except ValueError:
        return None

    return transaction_id, (house_value, 1)

house_transactions_value = (
    sc.textFile(input_path)
        .map(parse_record)
        .filter(lambda item: item is not None)
)

house_transactions_value.saveAsTextFile(output_path)
spark.stop()


#csv_df.show()