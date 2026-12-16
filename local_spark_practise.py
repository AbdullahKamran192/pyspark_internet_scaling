from pyspark.sql import SparkSession
import sys
from pyspark.sql import functions as f

spark = SparkSession \
    .builder \
    .appName("Python Spark SQL basic example") \
    .config("spark.some.config.option", "some-value") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

sc = spark.sparkContext

df = spark.createDataFrame([
    (2, "Alice", "Math"), (5, "Bob", "Physics"), (7, "Charlie", "Chemistry")],
    schema=["age", "name", "subject"]
)

custom_columns = ["transaction_id", "house_value", "date_sold", "postcode", "house_type", "old_new", "tenure_duration", "building_number", "unit_number", "street", "locality", "town", "district", "county", "category", "record_changes", "total_county_properties"]


#csv_df = spark.read.csv("hdfs://localhost:9000/spark_test/pp-2021.csv", header=True, inferSchema=True)

csv_df = (
    spark.read.option("header", "false")
    .option("inferSchema", "true")
    .csv("hdfs://localhost:9000/spark_test/pp-2021.csv")
    .toDF(*custom_columns)
)

# Test user data

test_user_data = {
    "house_value": 400000,
    "house_type": "D",
    "postcode": "GU2 9XH",
    "county": "surrey"
}

similar_house_price_factor = 0.1

house_value_high = test_user_data["house_value"] + (test_user_data["house_value"] * similar_house_price_factor)
house_value_low = test_user_data["house_value"] - (test_user_data["house_value"] * similar_house_price_factor)


# National Data

total_national_house_revenue = csv_df.agg(f.sum(csv_df.house_value)).collect()[0][0]
#total_house_quantity = csv_df.agg(f.count(csv_df.transaction_id)).collect()[0]
total_national_house_quantity = csv_df.count()
detached_houses = csv_df.filter(csv_df.house_type == 'D').agg(f.sum(csv_df.house_value)).collect()[0][0]


# Local Data

county_weights = {}

# Group by county name and sum house values
group_county_revenue = csv_df.groupBy("county").agg(
    f.sum("house_value").alias("county_revenue")
)
group_county_quantity = csv_df.groupBy("county").agg(
    f.count("*").alias("county_sold_quantity")
)
#group_county_total_properties = csv_df.groupBy("county").count()
# local_house_type_quantity = ....

local_total_properties = csv_df.dropDuplicates(['county']).select(csv_df.county, csv_df.total_county_properties)


similar_priced_houses = csv_df.filter((house_value_low < csv_df.house_value) & (csv_df.house_value < house_value_high))


local_similar_priced_houses = similar_priced_houses.groupBy("county").agg(
    f.count("*").alias("local_similar_priced_houses")
)


#.count().alias("local_similar_priced_houses").show()

# weights =



weights = group_county_revenue.join(group_county_quantity, on="county", how="inner").join(
    local_similar_priced_houses, on="county", how="inner").join(local_total_properties, on="county", how="inner")

weights.withColumn('local_revenue_per_property', weights.county_revenue / weights.county_sold_quantity).show()


csv_df.printSchema()




# print(total_national_house_revenue)
# print(total_national_house_quantity)
# print(detached_houses)


#csv_df.select(csv_df.house_type, csv_df.tenure_duration).show()

# csv_df.show()

#df.filter(df.age > 3).show()

#df.select(df.house_).show()