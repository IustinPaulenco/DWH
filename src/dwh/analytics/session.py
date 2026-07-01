from __future__ import annotations

import os

from pyspark.sql import SparkSession

from dwh.config import settings
from dwh.database import DATA


def _wire_windows_hadoop() -> None:
    # spark on windows needs winutils; use project-local .hadoop if present
    if os.name != "nt" or os.environ.get("HADOOP_HOME"):
        return
    root = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
    hadoop = os.path.join(root, ".hadoop")
    if os.path.exists(os.path.join(hadoop, "bin", "winutils.exe")):
        os.environ["HADOOP_HOME"] = hadoop
        os.environ["PATH"] = os.path.join(hadoop, "bin") + os.pathsep + os.environ.get("PATH", "")


def build_session(app_name: str) -> SparkSession:
    # spark needs java 17; use SPARK_JAVA_HOME if the system java is newer
    if settings.spark_java_home:
        os.environ["JAVA_HOME"] = settings.spark_java_home
    _wire_windows_hadoop()
    # local spark wired to mongo via the official connector (no docker)
    return (
        SparkSession.builder.master(settings.spark_master)
        .appName(app_name)
        .config("spark.jars.packages", settings.spark_mongo_connector)
        .config("spark.mongodb.read.connection.uri", settings.mongodb_uri)
        .config("spark.mongodb.write.connection.uri", settings.mongodb_uri)
        .config("spark.mongodb.read.database", settings.mongodb_db)
        .config("spark.mongodb.write.database", settings.mongodb_db)
        # keep the driver on loopback (avoids windows block-manager npe)
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .getOrCreate()
    )


def read_collection(spark: SparkSession, collection: str = DATA):
    return spark.read.format("mongodb").option("collection", collection).load()


def write_collection(dataframe, collection: str, mode: str = "append") -> None:
    dataframe.write.format("mongodb").option("collection", collection).mode(mode).save()
