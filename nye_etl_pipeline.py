from pyspark import pipelines as dp
from pyspark.sql import functions as F

#bronze Layer
@dp.table(name="taxi_bronze")
def taxi_bronze():
    return spark.readStream.table("samples.nyctaxi.trips")


#silver Layer
@dp.table(name="taxi_silver")
@dp.expect_or_drop("valid_data", "trip_distance > 0 AND fare_amount > 0")
@dp.expect_or_drop("valid_datetime", "pickup_datetime < dropoff_datetime")
def taxi_silver():
    return (
        spark.readStream.table("taxi_bronze")
        .withColumnRenamed("tpep_pickup_datetime", "pickup_datetime")
        .withColumnRenamed("tpep_dropoff_datetime", "dropoff_datetime")
    )


#gold Layer
@dp.table(name="taxi_gold")
def taxi_gold():
    return (
        spark.read.table("taxi_silver")
        .groupBy("pickup_datetime")
        .agg( 
            F.count("*").alias("total_trips"),
            F.sum("fare_amount").alias("total_revenue")
        )
    )
    
