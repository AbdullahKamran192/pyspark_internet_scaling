from pyspark.sql import SparkSession
import sys
from pyspark.sql import functions as f

def calculate_weight(column, min_value, max_value):

    if min_value == max_value:
        return f.when(column.isNull(), 1).otherwise(3)

    return f.when(column.isNull(), 1).otherwise(
        f.round(
            1 + (4 * ((column - min_value) / (max_value - min_value))), 2
        )
    )

def normalise_factor(factor_value, factor_total, factor_weight):
    if factor_total == 0:
        return f.lit(0)
    else:
        return (factor_value / factor_total) * factor_weight

spark = SparkSession \
    .builder \
    .appName("Python Spark SQL basic example") \
    .config("spark.some.config.option", "some-value") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

sc = spark.sparkContext

national_weight = 1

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

csv_df = csv_df.withColumn("postcode_district", f.split(f.col("postcode"), " ")[0])

# Test user data

test_user_data = {
    "house_value": 500000,
    "house_type": "D",
    "postcode": "GU2 9XH",
    "county": "SURREY"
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

# weights:
"""
county, county_revenue, county_sold_quantity, |local_similar_priced_houses|total_county_properties|local_revenue_per_property | local_average_quantity_sold
"""



county_weights = group_county_revenue.join(group_county_quantity, on="county", how="inner").join(
    local_similar_priced_houses, on="county", how="left").join(local_total_properties, on="county", how="inner")

county_weights = county_weights.withColumn('local_revenue_per_property', county_weights.county_revenue / county_weights.total_county_properties)

county_weights = county_weights.fillna(0, subset=["local_similar_priced_houses"])

county_weights = county_weights.withColumn('local_average_quantity_property_sold', county_weights.county_sold_quantity / county_weights.total_county_properties)


# Postcode District Weights

postcode_weights = csv_df.groupBy("postcode_district").agg(
    f.sum("house_value").alias("postcode_revenue"),

    f.count("*").alias("postcode_quantity"),

    f.sum(
        f.when((house_value_low < f.col("house_value")) &
               (f.col("house_value") < house_value_high), 1).otherwise(0)
    ).alias("postcode_similar_priced_houses")
)

# Postcode minimum and maximum

min_postcode_revenue = postcode_weights.select(f.min("postcode_revenue")).collect()[0][0]
max_postcode_revenue = postcode_weights.select(f.max("postcode_revenue")).collect()[0][0]

min_postcode_quantity = postcode_weights.select(f.min("postcode_quantity")).collect()[0][0]
max_postcode_quantity = postcode_weights.select(f.max("postcode_quantity")).collect()[0][0]

min_postcode_similar_priced_houses = postcode_weights.select(f.min("postcode_similar_priced_houses")).collect()[0][0]
max_postcode_similar_priced_houses = postcode_weights.select(f.max("postcode_similar_priced_houses")).collect()[0][0]



postcode_weights = postcode_weights.withColumns({
    "postcode_revenue_weight":
    calculate_weight(f.col("postcode_revenue"), min_postcode_revenue, max_postcode_revenue),
    "postcode_quantity_weight":
    calculate_weight(f.col("postcode_quantity"), min_postcode_quantity, max_postcode_quantity),
    "postcode_similar_priced_houses_weight":
    calculate_weight(f.col("postcode_similar_priced_houses"), min_postcode_similar_priced_houses, max_postcode_similar_priced_houses)

})

postcode_house_type_quantity = csv_df.groupBy("postcode_district").agg(
    f.sum(f.when(f.col("house_type") == "D", 1).otherwise(0)).alias("D_type"),
    f.sum(f.when(f.col("house_type") == "S", 1).otherwise(0)).alias("S_type"),
    f.sum(f.when(f.col("house_type") == "T", 1).otherwise(0)).alias("T_type"),
    f.sum(f.when(f.col("house_type") == "F", 1).otherwise(0)).alias("F_type"),
    f.sum(f.when(f.col("house_type") == "O", 1).otherwise(0)).alias("O_type"),
)

postcode_min_max_house_types = postcode_house_type_quantity.select(
    f.min(f.col("D_type")).alias("D_type_min"),
    f.max(f.col("D_type")).alias("D_type_max"),
    f.min(f.col("S_type")).alias("S_type_min"),
    f.max(f.col("S_type")).alias("S_type_max"),
    f.min(f.col("T_type")).alias("T_type_min"),
    f.max(f.col("T_type")).alias("T_type_max"),
    f.min(f.col("F_type")).alias("F_type_min"),
    f.max(f.col("F_type")).alias("F_type_max"),
    f.min(f.col("O_type")).alias("O_type_min"),
    f.max(f.col("O_type")).alias("O_type_max")
).collect()[0]

postcode_local_house_type_weight = postcode_house_type_quantity.withColumns({
    "D_type_weight": calculate_weight(
        f.col("D_type"), postcode_min_max_house_types["D_type_min"], postcode_min_max_house_types["D_type_max"]
    ),
    "S_type_weight": calculate_weight(
        f.col("S_type"), postcode_min_max_house_types["S_type_min"], postcode_min_max_house_types["S_type_max"]
    ),
    "T_type_weight": calculate_weight(
        f.col("T_type"), postcode_min_max_house_types["T_type_min"], postcode_min_max_house_types["T_type_max"]
    ),
    "F_type_weight": calculate_weight(
        f.col("F_type"), postcode_min_max_house_types["F_type_min"], postcode_min_max_house_types["F_type_max"]
    ),
    "O_type_weight": calculate_weight(
        f.col("O_type"), postcode_min_max_house_types["O_type_min"], postcode_min_max_house_types["O_type_max"]
    ),
})




# Local county weight

min_county_revenue = county_weights.select(f.min("local_revenue_per_property")).collect()[0][0]
max_county_revenue = county_weights.select(f.max("local_revenue_per_property")).collect()[0][0]

min_county_quantity = county_weights.select(f.min("local_average_quantity_property_sold")).collect()[0][0]
max_county_quantity = county_weights.select(f.max("local_average_quantity_property_sold")).collect()[0][0]

min_county_similar_priced_houses = county_weights.select(f.min("local_similar_priced_houses")).collect()[0][0]
max_county_similar_priced_houses = county_weights.select(f.max("local_similar_priced_houses")).collect()[0][0]



county_weights = county_weights.withColumns({
    "local_revenue_weight": calculate_weight(f.col("local_revenue_per_property"), min_county_revenue, max_county_revenue),
    "local_quantity_weight": calculate_weight(f.col("local_average_quantity_property_sold"), min_county_quantity, max_county_quantity),
    "local_similar_priced_houses_weight": calculate_weight(f.col("local_similar_priced_houses"), min_county_similar_priced_houses, max_county_similar_priced_houses)
})

county_weights.show()


# Local house type weights

county_local_house_type_quantity = csv_df.groupBy("county").agg(
    f.sum(f.when(f.col("house_type") == "D", 1).otherwise(0)).alias("D_type"),
    f.sum(f.when(f.col("house_type") == "S", 1).otherwise(0)).alias("S_type"),
    f.sum(f.when(f.col("house_type") == "T", 1).otherwise(0)).alias("T_type"),
    f.sum(f.when(f.col("house_type") == "F", 1).otherwise(0)).alias("F_type"),
    f.sum(f.when(f.col("house_type") == "O", 1).otherwise(0)).alias("O_type"),

)

county_local_house_type_quantity.show()

county_min_max_house_types = county_local_house_type_quantity.select(
    f.min(f.col("D_type")).alias("D_type_min"),
    f.max(f.col("D_type")).alias("D_type_max"),
    f.min(f.col("S_type")).alias("S_type_min"),
    f.max(f.col("S_type")).alias("S_type_max"),
    f.min(f.col("T_type")).alias("T_type_min"),
    f.max(f.col("T_type")).alias("T_type_max"),
    f.min(f.col("F_type")).alias("F_type_min"),
    f.max(f.col("F_type")).alias("F_type_max"),
    f.min(f.col("O_type")).alias("O_type_min"),
    f.max(f.col("O_type")).alias("O_type_max")
).collect()[0]


county_local_house_type_weight = county_local_house_type_quantity.withColumns({
    "D_type_weight": calculate_weight(
        f.col("D_type"), county_min_max_house_types["D_type_min"], county_min_max_house_types["D_type_max"]
    ),
    "S_type_weight": calculate_weight(
        f.col("S_type"), county_min_max_house_types["S_type_min"], county_min_max_house_types["S_type_max"]
    ),
    "T_type_weight": calculate_weight(
        f.col("T_type"), county_min_max_house_types["T_type_min"], county_min_max_house_types["T_type_max"]
    ),
    "F_type_weight": calculate_weight(
        f.col("F_type"), county_min_max_house_types["F_type_min"], county_min_max_house_types["F_type_max"]
    ),
    "O_type_weight": calculate_weight(
        f.col("O_type"), county_min_max_house_types["O_type_min"], county_min_max_house_types["O_type_max"]
    )
})


# output_path = "file:///home/user/Desktop/pyspark/weights"

# weights.coalesce(1).write.csv(output_path, header=True, mode="overwrite")

# output_path = "file:///home/user/Desktop/pyspark/house_type_weights"

# local_house_type_weight.coalesce(1).write.csv(output_path, header=True, mode="overwrite")

#************** DYNAMIC WEIGHTS HAVE BEEN CREATED/CALCULATED ************** "

# date statistics. a dataframe with 365 rows (days), each row storing national, county and postcode district
# data for that date.
# Columns include  national_revenue, national_quantity, county_quantity, county_revenue, postcode_revenue, etc.
# Only need data from user's county and postocode district, not other areas.


# min/start date in the dataset
start_date = csv_df.select(f.min("date_sold")).collect()[0][0]
#max/last date in the dataset
last_date = csv_df.select(f.max("date_sold")).collect()[0][0]


postcode_district = test_user_data["postcode"].partition(" ")[0]

# df_dates_statistics = csv_df.select('date_sold')

# df_dates_statistics.show(50)

# df_dates_statistics = df_dates_statistics.withColumns({
#     "national_revenue": csv_df.filter(f.col("date_sold") == csv_df.date_sold).agg(f.sum(csv_df.house_value)).collect()[0][0],
#     "national_quantity": csv_df.filter(f.col("date_sold") == csv_df.date_sold).agg(f.count("*")),
#     "county_revenue": csv_df.filter(
#         (f.col("date_sold") == csv_df.date_sold) & (f.col("county") == test_user_data["county"])
#     ).agg(f.sum(csv_df.house_value)).collect()[0][0]

# })


df_dates_statistics = csv_df.groupBy("date_sold").agg(
    f.sum("house_value").alias("national_revenue"),
    f.count("*").alias("national_quantity"),

    f.sum(
        f.when(f.col("county") == test_user_data["county"], f.col("house_value")).otherwise(0)
    ).alias("county_revenue"),

    f.sum(
        f.when(f.col("county") == test_user_data["county"], 1).otherwise(0)
    ).alias("county_quantity"),

    # county similar priced quantity

    f.sum(
        f.when(
            (f.col("county") == test_user_data["county"]) &
            (house_value_low < f.col("house_value")) & 
            (f.col("house_value") < house_value_high), 1).otherwise(0)
    ).alias("county_similar_priced_quantity"),

    # county house type quantity

    f.sum(
        f.when(
            (f.col("county") == test_user_data["county"]) & (f.col("house_type") == test_user_data["house_type"]),
            1
        ).otherwise(0)
    ).alias("county_house_type_quantity"),



    # postcode revenue

    f.sum(
        f.when(postcode_district == f.col("postcode_district"), f.col("house_value")).otherwise(0)
    ).alias("postcode_revenue"),


    #postcode_quantity

    f.sum(
        f.when(postcode_district == f.col("postcode_district"), 1).otherwise(0)
    ).alias("postcode_quantity"),

    #postcode_house_type_quantity

    f.sum(
        f.when(
            (f.split(f.col("postcode"), " ")[0] == postcode_district) &
            (f.col("house_type") == test_user_data["house_type"]), 1
        ).otherwise(0)
    ).alias("postcode_house_type_quantity"),

    #postcode_similar_priced_quantity

    f.sum(
        f.when(
            (f.split(f.col("postcode"), " ")[0] == postcode_district) &
            (house_value_low < f.col("house_value")) &
            (f.col("house_value") < house_value_high),1
        ).otherwise(0)
    ).alias("postcode_similar_priced_quantity")
)


df_dates_statistics =  df_dates_statistics.orderBy("date_sold")




# Normalise date_statistics

user_county_weights = county_weights.filter(f.col("county") == test_user_data["county"]).collect()[0]
user_county_house_type_weights = county_local_house_type_weight.filter(
    f.col("county") == test_user_data["county"]
).collect()[0]

user_postcode_weights = postcode_weights.filter(f.col("postcode_district") == postcode_district).collect()[0]

user_postcode_house_type_weights = postcode_local_house_type_weight.filter(
    f.col("postcode_district") == postcode_district
).collect()[0]

house_type = test_user_data["house_type"]

date_statistics_normalised = df_dates_statistics.select(
    "date_sold",

    normalise_factor(f.col("national_revenue"),total_national_house_revenue, national_weight).alias("national_revenue"),

    normalise_factor(f.col("national_quantity"), total_national_house_quantity, national_weight).alias("national_quantity"),

    normalise_factor(f.col("county_revenue"), user_county_weights["county_revenue"], user_county_weights["local_revenue_weight"]).alias("county_revenue"),

    normalise_factor(f.col("county_quantity"), user_county_weights["county_sold_quantity"], user_county_weights["local_quantity_weight"]).alias("county_quantity"),

    normalise_factor(f.col("county_similar_priced_quantity"), user_county_weights["local_similar_priced_houses"], user_county_weights["local_similar_priced_houses_weight"]).alias("county_similar_priced_quantity"),

    # county_house_type_quantity

    normalise_factor(
        f.col("county_house_type_quantity"),
        user_county_house_type_weights[house_type + "_type"],
        user_county_house_type_weights[house_type + "_type_weight"]
    ).alias("county_house_type_quantity"),

    # postcode revenue

    normalise_factor(f.col("postcode_revenue"), user_postcode_weights["postcode_revenue"], user_postcode_weights["postcode_revenue_weight"]).alias("postcode_revenue"),

    #postcode quantity

    normalise_factor(f.col("postcode_quantity"), user_postcode_weights["postcode_quantity"], user_postcode_weights["postcode_quantity_weight"]).alias("postcode_quantity"),

    # postcode similar priced quantity

    normalise_factor(f.col("postcode_similar_priced_quantity"), user_postcode_weights["postcode_similar_priced_houses"], user_postcode_weights["postcode_similar_priced_houses_weight"]).alias("postcode_similar_priced_quantity"),


    # postcode house type quantity

    normalise_factor(
        f.col("postcode_house_type_quantity"),
        user_postcode_house_type_weights[house_type + "_type"],
        user_postcode_house_type_weights[house_type + "_type_weight"]
    ).alias("postcode_house_type_quantity")
)


# sum the normalised date statistics into weeks statistics

week_statistics_normalised = date_statistics_normalised.groupBy(f.weekofyear('date_sold').alias('week')).agg(
    f.sum('national_revenue').alias('week_national_revenue'),
    f.sum('national_quantity').alias("'week_national_quantity"),
    f.sum('county_revenue').alias('week_county_revenue'),
    f.sum('county_quantity').alias('week_county_quantity'),
    f.sum('county_similar_priced_quantity').alias('week_similar_priced_quantity'),
    f.sum('county_house_type_quantity').alias('week_county_house_type_quantity'),
    f.sum('postcode_revenue').alias('week_postcode_revenue'),
    f.sum('postcode_quantity').alias('week_postcode_quantity'),
    f.sum("postcode_similar_priced_quantity").alias('week_postcode_similar_priced_quantity'),
    f.sum('postcode_house_type_quantity').alias("week_postcode_house_type_quantity")
)


week_statistics_normalised_ordered = week_statistics_normalised.orderBy(f.to_timestamp(f.col("date_sold"), "yyyy-MM-dd HH:mm:ss"))





# df_dates = (
#     spark.range(1)
#     .select(
#         f.explode(
#             f.sequence(
#                 f.to_date(f.lit(start_date)),
#                 f.to_date(f.lit(last_date)),
#                 f.expr("INTERVAL 1 DAY")
#             )
#         ).alias("date")
#     )
# )

# df_dates.show(50)












# Write weights dataframe to a csv file.

output_path = "file:///home/user/Desktop/pyspark/output"

week_statistics_normalised.coalesce(1).write.csv(output_path, header=True, mode="overwrite")




# print(total_national_house_revenue)
# print(total_national_house_quantity)
# print(detached_houses)


#csv_df.select(csv_df.house_type, csv_df.tenure_duration).show()

# csv_df.show()

#df.filter(df.age > 3).show()

#df.select(df.house_).show()