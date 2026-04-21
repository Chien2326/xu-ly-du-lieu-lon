import os
from pyspark.sql import functions as F
from pyspark.sql.window import Window  # Quan trọng: Phải có dòng này để chạy bước 4

def process_data(spark):
    print("\n" + "="*40)
    print("--- BẮT ĐẦU BƯỚC PROCESSING (RFM) ---")
    print("="*40)

    # 1. ĐỌC DỮ LIỆU TỪ LỚP RAW (BRONZE)
    # Đọc định dạng Parquet đã được tạo ra từ bước Ingestion
    input_path = "data/1_raw/online_retail_raw.parquet"
    if not os.path.exists(input_path):
        print(f"❌ Lỗi: Không tìm thấy dữ liệu thô tại {input_path}")
        return

    df = spark.read.parquet(input_path)

    # 2. LÀM SẠCH DỮ LIỆU (DATA CLEANING)
    # Loại bỏ khách hàng không có ID và các đơn hàng có số lượng/giá lỗi (<=0)
    df_clean = df.filter(
        (F.col("Customer ID").isNotNull()) & 
        (F.col("Quantity") > 0) & 
        (F.col("Price") > 0)
    )

    # 3. TÍNH TOÁN CÁC CHỈ SỐ RFM CƠ BẢN (SILVER STAGE)
    # Tạo cột doanh thu cho mỗi dòng
    df_clean = df_clean.withColumn("TotalSales", F.col("Quantity") * F.col("Price"))

    # Tìm ngày cuối cùng trong dữ liệu để tính khoảng cách ngày (Recency)
    max_date = df_clean.select(F.max("InvoiceDate")).collect()[0][0]
    
    # Gom nhóm theo từng khách hàng
    rfm_df = df_clean.groupBy("Customer ID").agg(
        F.datediff(F.lit(max_date), F.max("InvoiceDate")).alias("Recency"),
        F.countDistinct("Invoice").alias("Frequency"),
        F.sum("TotalSales").alias("Monetary")
    )

    # 4. PHÂN HẠNG ĐIỂM SỐ (RFM SCORING)
    # Chia dữ liệu thành 5 nhóm (ntile 5) - thang điểm từ 1 đến 5
    # R_Score: Ngày mua gần nhất càng nhỏ thì điểm càng cao (nên phải sắp xếp desc)
    rfm_scored = rfm_df \
        .withColumn("R_Score", F.ntile(5).over(Window.orderBy(F.col("Recency").desc()))) \
        .withColumn("F_Score", F.ntile(5).over(Window.orderBy(F.col("Frequency").asc()))) \
        .withColumn("M_Score", F.ntile(5).over(Window.orderBy(F.col("Monetary").asc())))

    # Tính tổng điểm để làm căn cứ phân nhóm
    rfm_scored = rfm_scored.withColumn("Total_Score", F.col("R_Score") + F.col("F_Score") + F.col("M_Score"))

    # 5. PHÂN NHÓM KHÁCH HÀNG (SEGMENTATION)
    # Dựa trên tổng điểm để gán nhãn loại khách hàng
    rfm_final = rfm_scored.withColumn("Segment", 
        F.when(F.col("Total_Score") >= 13, "VIP/Champions")
         .when(F.col("Total_Score") >= 9, "Loyal Customers")
         .when(F.col("Total_Score") >= 5, "At Risk")
         .otherwise("Lost Customers")
    )

    # Làm tròn cột Monetary cho đẹp báo cáo
    rfm_final = rfm_final.withColumn("Monetary", F.round(F.col("Monetary"), 2))

    # 6. LƯU TRỮ KẾT QUẢ CUỐI CÙNG (GOLD STAGE)
    # Lưu vào thư mục data/3_curated để sẵn sàng cho báo cáo/visualization
    output_dir = "data/3_curated"
    if not os.path.exists(output_dir):
        os.makedirs(output_dir)
        
    output_path = os.path.join(output_dir, "customer_segments.parquet")
    rfm_final.write.mode("overwrite").parquet(output_path)

    # 7. HIỂN THỊ KẾT QUẢ KIỂM TRA
    print(f"✅ Xử lý hoàn tất! Tổng số khách hàng: {rfm_final.count()}")
    print(f"✅ Kết quả cuối cùng đã lưu tại: {output_path}")
    print("\nBảng phân nhóm khách hàng mẫu (10 dòng đầu):")
    rfm_final.select("Customer ID", "Recency", "Frequency", "Monetary", "Total_Score", "Segment").show(10)