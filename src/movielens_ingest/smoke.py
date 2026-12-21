"""One-record integration probe for both database connectors."""
from __future__ import annotations
import argparse
import os


def mysql_connection(user, password):
    import mysql.connector
    return mysql.connector.connect(host=os.environ["MYSQL_HOST"], port=int(os.getenv("MYSQL_PORT", "3306")), user=user, password=password, database=os.environ["MYSQL_DATABASE"], connection_timeout=8)


def mongo_client(user, password):
    from pymongo import MongoClient
    return MongoClient(host=os.environ["MONGO_HOST"], port=int(os.getenv("MONGO_PORT", "27017")), username=user, password=password, authSource=os.environ["MONGO_DATABASE"], serverSelectionTimeoutMS=8000)


def seed_probe():
    conn = mysql_connection(os.environ["MYSQL_SEED_USER"], os.environ["MYSQL_SEED_PASSWORD"])
    client = mongo_client(os.environ["MONGO_SEED_USER"], os.environ["MONGO_SEED_PASSWORD"])
    try:
        cur = conn.cursor()
        cur.execute("CREATE TABLE IF NOT EXISTS connector_probe (probe_id INT PRIMARY KEY, payload VARCHAR(64) NOT NULL)")
        cur.execute("SELECT COUNT(*) FROM connector_probe")
        if cur.fetchone()[0]:
            raise RuntimeError("Smoke probe table is not empty; refusing to overwrite")
        if client[os.environ["MONGO_DATABASE"]]["connector_probe"].count_documents({}):
            raise RuntimeError("Smoke probe collection is not empty; refusing to overwrite")
        cur.execute("INSERT INTO connector_probe VALUES (1, 'jdbc-read-ok')")
        conn.commit()
        client[os.environ["MONGO_DATABASE"]]["connector_probe"].insert_one({"probe_id": 1, "payload": "mongo-read-ok"})
        print("Probe records created in project databases.")
    finally:
        conn.close()
        client.close()


def verify_probe():
    from pyspark.sql import SparkSession
    mu, mp = os.environ["MYSQL_READ_USER"], os.environ["MYSQL_READ_PASSWORD"]
    gu, gp = os.environ["MONGO_READ_USER"], os.environ["MONGO_READ_PASSWORD"]
    db = os.environ["MYSQL_DATABASE"]
    jdbc_url = f"jdbc:mysql://{os.environ['MYSQL_HOST']}:{os.getenv('MYSQL_PORT','3306')}/{db}?useSSL=false&allowPublicKeyRetrieval=true"
    mongo_uri = f"mongodb://{gu}:{gp}@{os.environ['MONGO_HOST']}:{os.getenv('MONGO_PORT','27017')}/{os.environ['MONGO_DATABASE']}?authSource={os.environ['MONGO_DATABASE']}"
    spark = (SparkSession.builder.master("local[2]").appName("BDA501ConnectorSmoke")
             .config("spark.ui.enabled", "false")
             .config("spark.driver.extraClassPath", "/opt/jars/*")
             .config("spark.executor.extraClassPath", "/opt/jars/*")
             .getOrCreate())
    try:
        mysql_rows = spark.read.format("jdbc").option("url", jdbc_url).option("dbtable", "connector_probe").option("user", mu).option("password", mp).option("driver", "com.mysql.cj.jdbc.Driver").load().collect()
        mongo_rows = spark.read.format("mongodb").option("connection.uri", mongo_uri).option("database", os.environ["MONGO_DATABASE"]).option("collection", "connector_probe").load().collect()
        assert [(r.probe_id, r.payload) for r in mysql_rows] == [(1, "jdbc-read-ok")], mysql_rows
        assert [(r.probe_id, r.payload) for r in mongo_rows] == [(1, "mongo-read-ok")], mongo_rows
        print("PASS: Spark JDBC read returned the expected probe row")
        print("PASS: Spark MongoDB connector read returned the expected probe row")
    finally:
        spark.stop()
        conn = mysql_connection(os.environ["MYSQL_SEED_USER"], os.environ["MYSQL_SEED_PASSWORD"])
        client = mongo_client(os.environ["MONGO_SEED_USER"], os.environ["MONGO_SEED_PASSWORD"])
        try:
            cur = conn.cursor()
            cur.execute("DROP TABLE IF EXISTS connector_probe")
            conn.commit()
            client[os.environ["MONGO_DATABASE"]]["connector_probe"].drop()
        finally:
            conn.close()
            client.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--phase", required=True, choices=("probe", "verify"))
    phase = parser.parse_args().phase
    seed_probe() if phase == "probe" else verify_probe()


if __name__ == "__main__":
    main()
