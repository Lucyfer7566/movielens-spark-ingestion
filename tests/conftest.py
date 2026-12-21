"""Use the image's packaged drivers from the first pytest Spark gateway onward."""
import os

# SparkSession.stop() does not replace the shared Py4J JVM; set its classpath
# before any test module starts Spark, including the pure DataFrame unit tests.
os.environ.setdefault("PYSPARK_SUBMIT_ARGS", "--driver-class-path /opt/jars/* pyspark-shell")
