"""Group ratings first, then preserve the whole movie catalog with LEFT JOIN."""
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, LongType, StringType, StructField, StructType

REPORT_SCHEMA = StructType([
    StructField("movie_id", IntegerType(), nullable=False),
    StructField("title", StringType(), nullable=False),
    StructField("rating_count", LongType(), nullable=False),
    StructField("avg_rating", DoubleType(), nullable=True),
])

def aggregate_ratings(ratings):
    return ratings.groupBy("movie_id").agg(F.count("rating").alias("rating_count"), F.avg("rating").alias("avg_rating"))

def build_report(movies, ratings):
    return movies.join(aggregate_ratings(ratings), "movie_id", "left").select(
        "movie_id", "title", F.coalesce(F.col("rating_count"),F.lit(0)).cast("long").alias("rating_count"), "avg_rating")

def audit_report(report, movies, ratings):
    n=report.count()
    total=report.agg(F.coalesce(F.sum("rating_count"),F.lit(0))).first()[0]
    if n != movies.count() or report.select("movie_id").distinct().count() != n:
        raise ValueError("report row count or uniqueness invariant failed")
    if total != ratings.count(): raise ValueError("report rating count invariant failed")
    bad=report.filter((F.col("rating_count")<0) | ((F.col("rating_count")==0)&F.col("avg_rating").isNotNull()) | ((F.col("rating_count")>0)&(F.col("avg_rating").isNull() | F.isnan("avg_rating") | (F.col("avg_rating")<0.5) | (F.col("avg_rating")>5.0)))).count()
    if bad: raise ValueError("report average/null invariant failed")
    return {"report_rows":n,"total_rating_count":int(total),"unrated_movies":report.filter(F.col("rating_count")==0).count()}
def write_report(report, path):
    report.orderBy("movie_id").coalesce(1).write.mode("errorifexists").option("header",True).option("nullValue", "").option("quoteAll", True).option("escape", '"').option("ignoreLeadingWhiteSpace", False).option("ignoreTrailingWhiteSpace", False).csv(str(path))
