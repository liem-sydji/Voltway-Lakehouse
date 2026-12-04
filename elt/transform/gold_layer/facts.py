from configs.config import *
spark = spark_builder('facts')


def fact_ride():
    rides = spark.read.parquet(f"s3a://{bucket}/silver/rides")
    dim_rider = spark.read.parquet(f"s3a://{bucket}/gold/dim_riders/").select("riders_sk","rider_id","valid_to_ts","valid_from_ts").withColumn("dim_rider_id",col("rider_id")).drop("rider_id")
    dim_ride_context = spark.read.parquet(f"s3a://{bucket}/gold/dim_ride_context/").select("ride_context_sk")

    fct_ride = rides.join(dim_rider, how="left", on=(rides.rider_id == dim_rider.dim_rider_id) & (rides.end_ts
                                >= dim_rider.valid_from_ts) & (rides.end_ts <= dim_rider.valid_to_ts))
    #fct_ride = fct_ride.drop("valid_from_ts","valid_to_ts","rider_id")
    fct_ride = fct_ride.withColumn("is_promo", when(col("promo_code").isNotNull(),lit(True)).otherwise(lit(False)))
    fct_ride = fct_ride.withColumn("ride_context_hash", sha2(concat_ws("|", col("unlock_channel").cast(StringType()),
                                                  col("end_reason").cast(StringType()),
                                                  col("is_promo").cast(StringType()),
                                                  col("is_test").cast(StringType())),256))
    fct_ride = fct_ride.join(dim_ride_context, on=dim_ride_context.ride_context_sk == fct_ride.ride_context_hash, how="left")

    fct_ride.select("dim_rider_id","rider_id","valid_from_ts","valid_to_ts","end_ts","riders_sk","ride_context_sk","ride_context_hash").show()


fact_ride()


