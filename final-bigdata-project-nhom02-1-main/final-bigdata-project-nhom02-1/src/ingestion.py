import os

def ingest_data(spark):
    print("--- Bắt đầu bước Ingestion ---")
    
    # 1. Tải dữ liệu tự động từ Kaggle
    dataset = "mashlyn/online-retail-ii-uci"
    raw_data_dir = "data/1_raw"
    
    if not os.path.exists(raw_data_dir):
        os.makedirs(raw_data_dir)

    print("Đang tải dữ liệu từ Kaggle...")
    # Lệnh này yêu cầu bạn đã có file kaggle.json trong C:\Users\Admin\.kaggle\
    os.system(f"kaggle datasets download -d {dataset} -p {raw_data_dir} --unzip")

    # 2. Đọc file CSV và lưu sang Parquet (Yêu cầu của đồ án)
    csv_file = os.path.join(raw_data_dir, "online_retail_II.csv")
    
    if os.path.exists(csv_file):
        # Sử dụng đối tượng spark được truyền từ main_pipeline
        df = spark.read.csv(csv_file, header=True, inferSchema=True)
        
        # Lưu xuống định dạng Parquet (Stage: Bronze/Raw)
        parquet_output = os.path.join(raw_data_dir, "online_retail_raw.parquet")
        df.write.mode("overwrite").parquet(parquet_output)
        
        print(f"✅ Ingestion thành công! Dữ liệu đã lưu tại: {parquet_output}")
    else:
        print("❌ Lỗi: Không tìm thấy file CSV sau khi tải! Kiểm tra lại Kaggle API.")

# Xóa bỏ phần if __name__ == "__main__" hoặc để trống để tránh chạy đơn lẻ lỗi Java