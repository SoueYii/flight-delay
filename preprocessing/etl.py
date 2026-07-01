"""
航班数据 Spark 分布式清洗（ETL）

适配 BTS 110 列完整格式（2025 年数据）：
  FlightDate → FL_DATE
  Reporting_Airline → 航司
  Origin/Dest → 起降机场
  CRSDepTime/DepTime/DepDelay → 起飞时间/延误
  CRSArrTime/ArrTime/ArrDelay → 到达时间/延误
  Cancelled/Diverted → 取消/备降
  Distance → 距离

运行方式：
  spark-submit --master yarn etl.py
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, when, isnan, isnull, lit, count, avg, stddev,
    min as spark_min, max as spark_max, round as spark_round,
    dayofweek, month, year as spark_year, hour
)
from pyspark.sql.types import IntegerType, FloatType, DateType
import os

# === BTS 110 列格式 → 统一列名映射 ===
COL_MAP = {
    "FlightDate": "FL_DATE",
    "Reporting_Airline": "OP_UNIQUE_CARRIER",
    "Origin": "ORIGIN",
    "Dest": "DEST",
    "CRSDepTime": "CRS_DEP_TIME",
    "DepTime": "DEP_TIME",
    "DepDelay": "DEP_DELAY",
    "DepDelayMinutes": "DEP_DELAY_MINUTES",
    "CRSArrTime": "CRS_ARR_TIME",
    "ArrTime": "ARR_TIME",
    "ArrDelay": "ARR_DELAY",
    "ArrDelayMinutes": "ARR_DELAY_MINUTES",
    "Cancelled": "CANCELLED",
    "Diverted": "DIVERTED",
    "Distance": "DISTANCE",
    "CarrierDelay": "CARRIER_DELAY",
    "WeatherDelay": "WEATHER_DELAY",
    "NASDelay": "NAS_DELAY",
    "SecurityDelay": "SECURITY_DELAY",
    "LateAircraftDelay": "LATE_AIRCRAFT_DELAY",
    "Year": "YEAR",
    "Month": "MONTH",
    "DayOfWeek": "DAY_OF_WEEK",
}

# === 配置 ===
HDFS_INPUT_PATH = "hdfs:///user/project/flight/raw/csv/flight_2025_*.csv"
HDFS_PARQUET_PATH = "hdfs://localhost:9000/user/project/flight/parquet/"

NULL_THRESHOLD = 0.8


def create_spark_session():
    """初始化 SparkSession"""
    return SparkSession.builder \
        .appName("FlightDelay_ETL") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .config("spark.sql.parquet.compression.codec", "snappy") \
        .getOrCreate()


def rename_columns(df):
    """将 BTS 110 列重命名为统一列名"""
    for old_name, new_name in COL_MAP.items():
        if old_name in df.columns:
            df = df.withColumnRenamed(old_name, new_name)
    return df


def load_raw_data(spark, path):
    """从 HDFS 加载原始 CSV 数据"""
    print(f"[ETL] 读取原始数据: {path}")
    df = spark.read \
        .option("header", "true") \
        .option("inferSchema", "true") \
        .option("mode", "PERMISSIVE") \
        .csv(path)

    # 重命名列
    df = rename_columns(df)

    n_rows = df.count()
    n_cols = len(df.columns)
    print(f"[ETL] 原始数据: {n_rows:,} 行, {n_cols} 列")
    return df


def handle_missing_values(df):
    """处理缺失值"""
    total = df.count()
    null_counts = df.select([
        count(when(isnull(c) | (col(c) == ""), c)).alias(c)
        for c in df.columns
    ]).collect()[0]

    print("[ETL] 各字段缺失情况:")
    drop_cols = []
    for c in df.columns:
        n_null = null_counts[c]
        ratio = n_null / total if total > 0 else 0
        print(f"  {c:25s}: {n_null:>8,} ({ratio:.2%})")
        if ratio > NULL_THRESHOLD:
            drop_cols.append(c)

    # 丢弃缺失过多的列
    if drop_cols:
        print(f"[ETL] 丢弃缺失过多的列: {drop_cols}")
        df = df.drop(*drop_cols)

    # CANCELLED 为 1 的航班补延误为 0
    if "CANCELLED" in df.columns:
        df = df.withColumn(
            "DEP_DELAY",
            when(col("CANCELLED") == 1, 0).otherwise(col("DEP_DELAY"))
        ).withColumn(
            "ARR_DELAY",
            when(col("CANCELLED") == 1, 0).otherwise(col("ARR_DELAY"))
        )

    # 数值空值补 0
    for c in ["DEP_DELAY", "ARR_DELAY", "DISTANCE", "CARRIER_DELAY", "WEATHER_DELAY"]:
        if c in df.columns:
            df = df.fillna({c: 0})

    # 分类空值补 "UNKNOWN"
    for c in ["OP_UNIQUE_CARRIER", "ORIGIN", "DEST"]:
        if c in df.columns:
            df = df.fillna({c: "UNKNOWN"})

    print(f"[ETL] 缺失值处理完成, 剩余 {df.count():,} 行")
    return df


def filter_anomalies(df):
    """过滤异常值"""
    n_before = df.count()

    if "DISTANCE" in df.columns:
        df = df.filter((col("DISTANCE").isNull()) | (col("DISTANCE") > 0))

    if "DEP_DELAY" in df.columns:
        df = df.filter(
            col("DEP_DELAY").isNull() |
            col("DEP_DELAY").cast("float").between(-1440, 1440)
        )

    if "ARR_DELAY" in df.columns:
        df = df.filter(
            col("ARR_DELAY").isNull() |
            col("ARR_DELAY").cast("float").between(-1440, 1440)
        )

    n_after = df.count()
    print(f"[ETL] 异常过滤: {n_before - n_after:,} 行移除 (剩余 {n_after:,} 行)")
    return df


def add_features(df):
    """特征工程 — 添加衍生字段"""
    print("[ETL] 特征工程...")

    # 1. 日期格式化
    if "FL_DATE" in df.columns:
        df = df.withColumn("FL_DATE", col("FL_DATE").cast(DateType()))

    # 2. 时间特征（从已有 YEAR/MONTH/DAY_OF_WEEK）
    if "YEAR" in df.columns:
        df = df.withColumn("year", col("YEAR").cast(IntegerType()))
    if "MONTH" in df.columns:
        df = df.withColumn("month_num", col("MONTH").cast(IntegerType()))
    if "DAY_OF_WEEK" in df.columns:
        df = df.withColumn("day_of_week", col("DAY_OF_WEEK").cast(IntegerType()))

    # 3. 出发时段
    if "CRS_DEP_TIME" in df.columns:
        df = df.withColumn("dep_hour", (col("CRS_DEP_TIME") / 100).cast(IntegerType()))
        df = df.withColumn(
            "time_slot",
            when(col("dep_hour") < 6, lit("凌晨 (0-6)"))
            .when(col("dep_hour") < 12, lit("上午 (6-12)"))
            .when(col("dep_hour") < 18, lit("下午 (12-18)"))
            .otherwise(lit("晚间 (18-24)"))
        )

    # 4. 季节
    if "month_num" in df.columns:
        df = df.withColumn(
            "season",
            when(col("month_num").isin([3, 4, 5]), lit("春季"))
            .when(col("month_num").isin([6, 7, 8]), lit("夏季"))
            .when(col("month_num").isin([9, 10, 11]), lit("秋季"))
            .otherwise(lit("冬季"))
        )

    # 5. 延误标签
    if "ARR_DELAY" in df.columns and "CANCELLED" in df.columns:
        df = df.withColumn(
            "is_delayed",
            when((col("ARR_DELAY") > 15) | (col("CANCELLED") == 1), lit(1)).otherwise(0)
        )

    # 6. 延误等级
    if "ARR_DELAY" in df.columns:
        df = df.withColumn(
            "delay_level",
            when(col("ARR_DELAY") <= 0, lit("准点/提前"))
            .when(col("ARR_DELAY") <= 15, lit("轻微 (1-15分)"))
            .when(col("ARR_DELAY") <= 60, lit("中等 (16-60分)"))
            .when(col("ARR_DELAY") <= 180, lit("严重 (1-3小时)"))
            .otherwise(lit("非常严重 (>3小时)"))
        )

    print(f"[ETL] 特征工程完成: {len(df.columns)} 列")
    return df


def write_clean_data(df, parquet_path):
    """写入 Parquet 到 HDFS（跳过 Hive，直接写 Parquet 文件）"""
    if "year" not in df.columns:
        df = df.withColumn("year", col("YEAR"))

    # 写入 Parquet
    print(f"[ETL] 写入 Parquet: {parquet_path}")
    df.write \
        .mode("overwrite") \
        .partitionBy("year") \
        .parquet(parquet_path)

    # 同时写一份到 D 盘本地（供可视化直接读）
    local_path = "/mnt/d/KS/flight-delay/data/cleaned/flights_clean.parquet"
    print(f"[ETL] 写入本地: {local_path}")
    df.write \
        .mode("overwrite") \
        .parquet(local_path)

    print("[ETL] 清洗数据写入完成")
    print(f"[ETL] 路径: {parquet_path}")
    print(f"[ETL] 本地: {local_path}")


def run_quality_report(df):
    """数据质量报告"""
    print(f"\n{'='*50}")
    print("📊 数据质量报告")
    print(f"{'='*50}")

    report_rows = df.count()
    if "ARR_DELAY" in df.columns and "CANCELLED" in df.columns:
        delay_rate = df.filter(col("is_delayed") == 1).count() / report_rows * 100
        cancel_rate = df.filter(col("CANCELLED") == 1).count() / report_rows * 100
    else:
        delay_rate = cancel_rate = 0

    print(f"总行数:      {report_rows:>12,}")
    print(f"延误率:      {delay_rate:>12.2f}%")
    print(f"取消率:      {cancel_rate:>12.2f}%")

    # 统计延误均值
    if "DEP_DELAY" in df.columns:
        stats = df.select(
            spark_round(avg("DEP_DELAY"), 2).alias("avg_dep_delay"),
            spark_round(avg("ARR_DELAY"), 2).alias("avg_arr_delay"),
            spark_round(avg("DISTANCE"), 0).alias("avg_distance"),
        ).collect()[0]
        print(f"平均起飞延误: {stats['avg_dep_delay']} 分钟")
        print(f"平均到达延误: {stats['avg_arr_delay']} 分钟")
        print(f"平均飞行距离: {stats['avg_distance']} 英里")

    print(f"{'='*50}\n")


if __name__ == "__main__":
    spark = create_spark_session()

    # 1. 加载原始数据
    raw_df = load_raw_data(spark, HDFS_INPUT_PATH)

    # 2. 处理缺失值
    clean_df = handle_missing_values(raw_df)

    # 3. 过滤异常值
    clean_df = filter_anomalies(clean_df)

    # 4. 特征工程
    clean_df = add_features(clean_df)

    # 5. 质量报告
    run_quality_report(clean_df)

    # 6. 写入 HDFS Parquet + 本地
    write_clean_data(clean_df, HDFS_PARQUET_PATH)

    spark.stop()
