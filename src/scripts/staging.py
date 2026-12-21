from pyspark.sql import SparkSession, Window, functions as F

geo_path = "/user/sa655a3b283574c90835c25ecg1/project_potok/raw/geo"
events_path = "/user/sa655a3b283574c90835c25ecg1/project_potok/raw/events"
root = "/user/sa655a3b283574c90835c25ecg1/project_potok/staging"
EARTH_RADIUS_KM = 6371

if __name__ == "__main__":

    spark = SparkSession.builder.appName("Build staging").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")

    
    raw_geo = spark.read.parquet(geo_path)

    zones = F.create_map(
        F.lit(1), F.lit("Australia/Sydney"),
        F.lit(2), F.lit("Australia/Melbourne"),
        F.lit(3), F.lit("Australia/Brisbane"),
        F.lit(4), F.lit("Australia/Perth"),
        F.lit(5), F.lit("Australia/Adelaide"),
        F.lit(6), F.lit("Australia/Brisbane"),
        F.lit(7), F.lit("Australia/Melbourne"),
        F.lit(8), F.lit("Australia/Sydney"),
        F.lit(9), F.lit("Australia/Sydney"),
        F.lit(10), F.lit("Australia/Sydney"),
        F.lit(11), F.lit("Australia/Melbourne"),
        F.lit(12), F.lit("Australia/Hobart"),
        F.lit(13), F.lit("Australia/Brisbane"),
        F.lit(14), F.lit("Australia/Brisbane"),
        F.lit(15), F.lit("Australia/Brisbane"),
        F.lit(16), F.lit("Australia/Brisbane"),
        F.lit(17), F.lit("Australia/Darwin"),
        F.lit(18), F.lit("Australia/Melbourne"),
        F.lit(19), F.lit("Australia/Melbourne"),
        F.lit(20), F.lit("Australia/Hobart"),
        F.lit(21), F.lit("Australia/Brisbane"),
        F.lit(22), F.lit("Australia/Brisbane"),
        F.lit(23), F.lit("Australia/Sydney"),
        F.lit(24), F.lit("Australia/Perth"),
    )

    geo = (
        raw_geo.select(
            F.col("id").cast("long").alias("city_id"),
            F.trim("city").alias("city"),
            F.regexp_replace("lat", ",", ".").cast("double").alias("city_lat"),
            F.regexp_replace("lng", ",", ".").cast("double").alias("city_lon"),
        )
        .withColumn("city_lat_rad", F.radians("city_lat"))
        .withColumn("city_lon_rad", F.radians("city_lon"))
        .withColumn("timezone", zones[F.col("city_id").cast("int")])
    )


    geo.coalesce(1).write.mode("overwrite").parquet(f"{root}/geo")


    events = spark.read.parquet(events_path)

    messages = (
        events.filter(F.col("event_type") == "message")
        .select(
            F.col("event.message_from").alias("user_id"),
            F.col("event.message_id").alias("message_id"),
            F.coalesce(
                F.to_timestamp("event.message_ts"), F.to_timestamp("event.datetime")
            ).alias("message_ts"),
            F.col("lat").alias("message_lat"),
            F.col("lon").alias("message_lon"),
        )
        .dropna(subset=["user_id", "message_ts"])
    )

    lat = F.radians("message_lat")
    lon = F.radians("message_lon")
    a = (
        F.sin((lat - F.col("city_lat_rad")) / 2) ** 2
        + F.cos(lat) * F.cos("city_lat_rad")
        * F.sin((lon - F.col("city_lon_rad")) / 2) ** 2
    )

    # Минимум по a совпадает с минимумом расстояния. 

    nearest = (
        messages.withColumn("_row", F.monotonically_increasing_id())
        .crossJoin(F.broadcast(geo.select("city_id", "city", "city_lat_rad", "city_lon_rad")))
        .groupBy("_row", *messages.columns)
        .agg(F.min(F.struct(a.alias("a"), "city_id", "city")).alias("nearest"))
    )

    messages_geo = nearest.select(
        *messages.columns, 
        "nearest.city_id",
        "nearest.city",
        (2 * EARTH_RADIUS_KM * F.asin(F.sqrt(F.col("nearest.a")))).alias("distance"),
        F.to_date("message_ts").alias("date"),
    )


    # Pапись сообщений по датам
    messages_geo.write.mode("overwrite").partitionBy("date").parquet(f"{root}/messages_geo")

    # Последнее местоположение каждого пользователя

    messages_geo = spark.read.parquet(f"{root}/messages_geo")

    latest = (
        Window
        .partitionBy('user_id')
        .orderBy(
            F.col('message_ts').desc()
        )
    )

    user_location = (
        messages_geo.withColumn("rn", F.row_number().over(latest))
        .filter(F.col("rn") == 1)
        .select(
            "user_id", 
             F.col("city_id").alias("zone_id"), 
             "message_ts",
            "message_lat",
             "message_lon",
            F.radians("message_lat").alias("lat_rad"),
            F.radians("message_lon").alias("lon_rad"),
        )
    )



    user_location.write.mode("overwrite").parquet(f"{root}/user_location")

    spark.stop()