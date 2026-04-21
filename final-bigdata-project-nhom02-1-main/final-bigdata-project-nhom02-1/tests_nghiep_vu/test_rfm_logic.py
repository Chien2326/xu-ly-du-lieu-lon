import os
import sys
import unittest

# 1. Cấu hình cứng để tránh lỗi Windows Socket
os.environ["JAVA_HOME"] = r"E:\Java\jdk17.0.18_9"
os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

JAVA_OPTS = (
    "--add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.lang.invoke=ALL-UNNAMED "
    "--add-opens=java.base/java.net=ALL-UNNAMED --add-opens=java.base/java.io=ALL-UNNAMED "
    "--add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/sun.nio.ch=ALL-UNNAMED "
    "--add-opens=java.security.jgss/sun.security.krb5=ALL-UNNAMED"
)
os.environ["JDK_JAVA_OPTIONS"] = JAVA_OPTS

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

class TestRFMLogic(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.builder \
            .master("local[1]") \
            .appName("UnitTest_RFM") \
            .config("spark.driver.host", "127.0.0.1") \
            .config("spark.driver.bindAddress", "127.0.0.1") \
            .config("spark.python.worker.reuse", "true") \
            .config("spark.sql.execution.pyspark.udf.faulthandler.enabled", "true") \
            .config("spark.driver.extraJavaOptions", JAVA_OPTS) \
            .config("spark.executor.extraJavaOptions", JAVA_OPTS) \
            .getOrCreate()
        cls.spark.sparkContext.setLogLevel("ERROR")

    def test_segmentation_logic(self):
        data = [(1, 15, "VIP/Champions"), (2, 3, "Lost Customers")]
        columns = ["ID", "Total_Score", "Expected"]
        df = self.spark.createDataFrame(data, columns)

        df_result = df.withColumn("Segment", 
            F.when(F.col("Total_Score") >= 13, "VIP/Champions").otherwise("Lost Customers")
        )
        
        # Kiểm tra từng dòng
        for row in df_result.collect():
            self.assertEqual(row['Segment'], row['Expected'])

    @classmethod
    def tearDownClass(cls):
        if hasattr(cls, 'spark'):
            cls.spark.stop()

if __name__ == '__main__':
    unittest.main()