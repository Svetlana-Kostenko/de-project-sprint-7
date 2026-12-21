import logging
from pyspark.sql import SparkSession, Window, functions as F

ROOT = "/user/sa655a3b283574c90835c25ecg1/project_potok"
EVENTS = f"{ROOT}/raw/events"
STAGING = f"{ROOT}/staging"
MARTS = f"{ROOT}/marts"
EARTH_RADIUS_KM = 6371

logger = logging.getLogger("marts")


def with_local_time(spark, df, utc_column):
    zones = spark.read.parquet(f"{STAGING}/geo").select(F.col("city_id").alias("zone_id"), "timezone")
    return (
        df.join(F.broadcast(zones), "zone_id", "left")
        .withColumn("local_time", F.from_utc_timestamp(F.col(utc_column), F.col("timezone")))
    )


def users(spark):
    # Пропуски дней допускаем, поскольку пользователь может писать редко.
    # Новое посещение начинается только при смене города.
    order = Window.partitionBy("user_id").orderBy("message_ts")
    cumulative = order.rowsBetween(Window.unboundedPreceding, Window.currentRow)
    visits = (
        spark.read.parquet(f"{STAGING}/messages_geo")
        .withColumn("prev", F.lag("city_id").over(order))
        .withColumn("changed", F.when(F.col("prev") == F.col("city_id"), 0).otherwise(1))
        .withColumn("visit_id", F.sum("changed").over(cumulative))
        .groupBy("user_id", "visit_id", "city_id", "city")
        .agg(F.min("message_ts").alias("start_ts"), F.max("message_ts").alias("end_ts"))
        .withColumn("days", F.datediff("end_ts", "start_ts"))
    )

    visit = F.struct("visit_id", "city")
    users = (
        visits.groupBy("user_id")
        .agg(
            F.max(F.struct("visit_id", "city_id", "city", "end_ts")).alias("latest"),
            F.max(F.when(F.col("days") > 27, visit)).alias("home"),
            F.count("*").alias("travel_count"),
            F.sort_array(F.collect_list(visit)).alias("route"),
        )
        .select(
            "user_id",
            F.col("latest.city_id").alias("zone_id"),
            F.col("latest.city").alias("act_city"), 
            F.col("home.city").alias("home_city"),
            "travel_count",
            F.expr("transform(route, v -> v.city)").alias("travel_array"),
            F.col("latest.end_ts").alias("time_utc"),
        )
    )
    return with_local_time(spark, users, "time_utc").select(
        "user_id", "act_city", "home_city", "travel_count", "travel_array", "local_time"
    )


def zones(spark):
    raw = spark.read.parquet(EVENTS)
    locations = spark.read.parquet(f"{STAGING}/user_location").select("user_id", "zone_id")
    messages = spark.read.parquet(f"{STAGING}/messages_geo").select(
        F.col("city_id").alias("zone_id"), F.col("message_ts").alias("ts"),
        F.lit("message").alias("kind"),
    )
    # Дату регистрации берём из полной истории, включая сообщения без GPS.
    # Регистрации, реакции и подписки относим к последней известной зоне.
    registrations = (
        raw.filter(F.col("event_type") == "message")
        .groupBy(F.col("event.message_from").alias("user_id"))
        .agg(F.min(F.coalesce(F.to_timestamp("event.message_ts"),
                              F.to_timestamp("event.datetime"))).alias("ts"))
        .withColumn("kind", F.lit("user"))
    )
    
    actions = (
        raw.filter(F.col("event_type").isin("reaction", "subscription"))
        .select(
            F.when(F.col("event_type") == "reaction", F.col("event.reaction_from"))
                .otherwise(F.col("event.user")).cast("long").alias("user_id"),
            F.to_timestamp("event.datetime").alias("ts"),
            F.col("event_type").alias("kind"),
        )
    )
    
    other = (actions.unionByName(registrations).dropna()
             .join(locations, "user_id").select("zone_id", "ts", "kind"))
    
    events = messages.unionByName(other)

   
    counts = (
        events
        .withColumn("month",  F.to_date(F.trunc("ts", "month")))
        .withColumn("week", F.to_date(F.date_trunc("week", "ts")))
        .groupBy("month", "week", "zone_id")
        .agg(
            F.count(F.when(F.col("kind") == "message", 1)).alias("message"),
            F.count(F.when(F.col("kind") == "reaction", 1)).alias("reaction"),
            F.count(F.when(F.col("kind") == "subscription", 1)).alias("subscription"),
            F.count(F.when(F.col("kind") == "user", 1)).alias("user"),
        )
    )

    
    week = Window.partitionBy("zone_id", "week")
    month = Window.partitionBy("zone_id", "month")
    
    return counts.select(
        "month", "week", "zone_id",
        F.sum("message").over(week).alias("week_message"),
        F.sum("reaction").over(week).alias("week_reaction"),
        F.sum("subscription").over(week).alias("week_subscription"),
        F.sum("user").over(week).alias("week_user"),
        F.sum("message").over(month).alias("month_message"),
        F.sum("reaction").over(month).alias("month_reaction"),
        F.sum("subscription").over(month).alias("month_subscription"),
        F.sum("user").over(month).alias("month_user"),
    )


def friends(spark):
    raw = spark.read.parquet(EVENTS)
    
    subscriptions = (
        raw.filter(F.col("event_type") == "subscription")
        .select(F.col("event.user").cast("long").alias("user_id"),
                F.col("event.subscription_channel").alias("channel"))
        .dropna().distinct()
    )
    
    contacts = (
        raw.filter(F.col("event_type") == "message")
        .select(F.col("event.message_from").alias("src"),
                F.col("event.message_to").alias("dst"))
        .dropna()
        .select(F.least("src", "dst").alias("user_left"),
                F.greatest("src", "dst").alias("user_right")).distinct()
    )
    
    members = subscriptions.join(spark.read.parquet(f"{STAGING}/user_location"), "user_id").select(
        "channel", "user_id", "zone_id", "lat_rad", "lon_rad"
    )
    
    # Полосы шириной 2 км по широте сокращают число сравнений на крупных каналах.
    # Соседние полосы нужны для пар по разные стороны границы.
    
    members = members.withColumn("band", F.floor(F.col("lat_rad") * EARTH_RADIUS_KM / 2))
    left = members.alias("l")
    right = members.withColumn(
        "band", F.explode(F.array(F.col("band") - 1, F.col("band"), F.col("band") + 1))
    ).alias("r")
    
    a = (
        F.sin((F.col("l.lat_rad") - F.col("r.lat_rad")) / 2) ** 2
        + F.cos("l.lat_rad") * F.cos("r.lat_rad")
        * F.sin((F.col("l.lon_rad") - F.col("r.lon_rad")) / 2) ** 2
    )
    distance = (
    2 * EARTH_RADIUS_KM *
    F.asin(F.sqrt(a))
    )
    
    # Для пары на границе зон используем зону пользователя с меньшим ID.
    pairs = (
        left.join(right, ["channel", "band"])
        .filter((F.col("l.user_id") < F.col("r.user_id")) & (distance <= 1.0))
        .select(F.col("l.user_id").alias("user_left"), F.col("r.user_id").alias("user_right"),
                F.col("l.zone_id").alias("zone_id"))
        .distinct()
        .join(contacts, ["user_left", "user_right"], "left_anti")
        .withColumn("processed_dttm", F.current_timestamp())
    )
    return with_local_time(spark, pairs, "processed_dttm").select(
        "user_left", "user_right", "processed_dttm", "zone_id", "local_time"
    )

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    spark = SparkSession.builder.appName("Build marts").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")

    try:
        logger.info("users started")
        users(spark).write.mode("overwrite").parquet(f"{MARTS}/users")
        logger.info("users success")

        logger.info("zones started")
        zones(spark).write.mode("overwrite").partitionBy("month").parquet(f"{MARTS}/zones")
        logger.info("zones success")

        logger.info("friends started")
        friends(spark).write.mode("overwrite").parquet(f"{MARTS}/friends")
        logger.info("friends success")

    except Exception:
        logger.exception("Build marts failed")
        raise
    finally:
        spark.stop()
