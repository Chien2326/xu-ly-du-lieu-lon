import sys
import os

# 1. THIẾT LẬP MÔI TRƯỜNG JAVA 11 (CÁCH LY)
# Thay đường dẫn này bằng thư mục bạn vừa giải nén Java 11
os.environ["JAVA_HOME"] = r"E:\Java\jdk17.0.18_9" 
os.environ["PATH"] = os.environ["JAVA_HOME"] + r"\bin;" + os.environ["PATH"]


# Thiết lập HADOOP_HOME nếu bạn đã tải winutils.exe (để tránh lỗi ghi file trên Windows)
# os.environ["HADOOP_HOME"] = r"C:\hadoop" # Bỏ comment nếu bạn đã setup thư mục này
os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["PATH"] = os.environ["JAVA_HOME"] + r"\bin;" + os.environ["HADOOP_HOME"] + r"\bin;" + os.environ["PATH"]

from pyspark.sql import SparkSession

# 2. CẤU HÌNH ĐƯỜNG DẪN MODULE
sys.path.append(os.path.join(os.path.dirname(__file__), 'src'))

try:
    from ingestion import ingest_data
    from processing import process_data
except ImportError as e:
    print(f"❌ Lỗi: Không tìm thấy module trong thư mục 'src'. \nChi tiết: {e}")

def run_pipeline():
    # 3. KHỞI TẠO SPARK SESSION (TỐI ƯU CHO JAVA 11)
    # Vì dùng Java 11, ta không cần các dòng --add-opens phức tạp nữa
    spark = SparkSession.builder \
        .appName("BigDataProject") \
        .config("spark.driver.extraJavaOptions", 
                "--add-opens=java.base/java.nio=ALL-UNNAMED "
                "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED "
                "--add-opens=java.security/java.security=ALL-UNNAMED") \
        .config("spark.executor.extraJavaOptions", 
                "--add-opens=java.base/java.nio=ALL-UNNAMED "
                "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED "
                "--add-opens=java.security/java.security=ALL-UNNAMED") \
        .config("spark.hadoop.fs.nativeio.set.lastmodified", "false") \
        .getOrCreate()

    # Thiết lập log level để console gọn sạch hơn
    spark.sparkContext.setLogLevel("ERROR")

    print("\n" + "="*40)
    print("      BẮT ĐẦU CHẠY DATA PIPELINE")
    print("="*40)

    try:
        # Bước 1: Ingestion (Thu thập)
        # Truyền spark vào hàm để dùng chung một session duy nhất
        print("\n[STEP 1] Đang thực hiện Ingestion...")
        ingest_data(spark) 

        # Bước 2: Processing (Xử lý RFM)
        print("\n[STEP 2] Đang thực hiện Processing...")
        process_data(spark)

        print("\n" + "="*40)
        print("   ✅ TẤT CẢ CÁC BƯỚC ĐÃ HOÀN TẤT!")
        print("="*40)

    except Exception as e:
        print(f"\n❌ Pipeline gặp lỗi nghiêm trọng: {e}")
    finally:
        # Luôn luôn đóng session để giải phóng RAM cho Eclipse/HeriDB
        spark.stop()

if __name__ == "__main__":
    run_pipeline()