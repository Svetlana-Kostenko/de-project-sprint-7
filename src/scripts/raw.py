import logging
from pyspark.sql import SparkSession


GEO_PATH = "/user/sa655a3b283574c90835c25ecg1/geo.csv"
EVENTS_PATH = "/user/master/data/geo/events"
RAW_PATH = "/user/sa655a3b283574c90835c25ecg1/project_potok/raw"


class RawLoader:
    def __init__(self, spark):
        self.spark = spark

    def run(self):
        geo = self.spark.read.csv(GEO_PATH, header=True, sep=";")
        events = self.spark.read.parquet(EVENTS_PATH)

        logging.info("Загрузка справочника в %s/geo", RAW_PATH)
        geo.coalesce(1).write.mode("overwrite").parquet(f"{RAW_PATH}/geo")

        logging.info("Загрузка событий в %s/events", RAW_PATH)
        events.write.mode("overwrite").partitionBy("date").parquet(f"{RAW_PATH}/events")
        logging.info("Загрузка raw завершена")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    session = SparkSession.builder.master("local").appName("Load raw").getOrCreate()
    try:
        RawLoader(session).run()
    finally:
        session.stop()