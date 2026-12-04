"""
test_thrift_link.py - proves that SQL clients (like Superset) can read Spark data directly.

It starts the Spark Thrift Server, creates one global temp view, and queries it
with PyHive - the same driver Superset uses.

Run on your PC:  pip install pyspark==3.5.1 pyhive thrift && python3 tests/test_thrift_link.py
"""
import time
from pyspark.sql import SparkSession
from pyhive import hive

spark = (SparkSession.builder.master("local[2]").appName("thrift-test")
         .config("spark.sql.warehouse.dir", "/tmp/spark-warehouse-test")
         .config("spark.hadoop.javax.jdo.option.ConnectionURL",
                 "jdbc:derby:;databaseName=/tmp/metastore_db_test;create=true")
         .config("spark.hadoop.hive.server2.thrift.port", "10055")
         .config("spark.hadoop.hive.server2.thrift.bind.host", "0.0.0.0")
         .config("spark.hadoop.hive.server2.authentication", "NOSASL")
         .enableHiveSupport().getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

spark.createDataFrame([("demo/repo", 5), ("demo/other", 2)], "repo STRING, stars INT") \
     .createOrReplaceGlobalTempView("demo_view")

spark._jvm.org.apache.spark.sql.hive.thriftserver.HiveThriftServer2.startWithContext(
    spark._jsparkSession.sqlContext())
time.sleep(5)

conn = hive.connect(host="localhost", port=10055, username="superset", auth="NOSASL")
cur = conn.cursor()
cur.execute("SELECT repo, stars FROM global_temp.demo_view ORDER BY stars DESC")
print("Rows read through the Thrift Server:", cur.fetchall())
spark.stop()
