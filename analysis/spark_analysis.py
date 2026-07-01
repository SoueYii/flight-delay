"""
航班延误 — Spark SQL 多维分析

分析维度：
  1. 航司准点率排名
  2. 机场延误排名
  3. 时段延误规律
  4. 季节影响
  5. 热门航线延误率
  6. 月趋势分析

运行方式：
  spark-submit spark_analysis.py
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, count, avg, round as spark_round, when, desc, asc
)
from pyspark.sql.window import Window
import json


def create_spark_session():
    return SparkSession.builder \
        .appName("FlightDelay_Analysis") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.hadoop.fs.defaultFS", "hdfs://localhost:9000") \
        .getOrCreate()


def load_flights(spark):
    """从 HDFS Parquet 加载数据"""
    print("[分析] 加载清洗后 Parquet 数据...")
    df = spark.read.parquet("hdfs://localhost:9000/user/project/flight/parquet/")
    print(f"[分析] 加载完成: {df.count():,} 行")
    return df


def analysis_1_carrier_on_time_performance(df):
    """1. 航司准点率排名"""
    print("\n" + "="*60)
    print("📊 分析 1: 航司准点率排名")
    print("="*60)

    result = df.groupBy("OP_UNIQUE_CARRIER").agg(
        count("*").alias("total_flights"),
        spark_round(avg("ARR_DELAY"), 2).alias("avg_arr_delay"),
        spark_round(
            avg(when(col("is_delayed") == 0, 1).otherwise(0)) * 100, 2
        ).alias("on_time_rate"),
        spark_round(avg(when(col("is_delayed") == 1, col("ARR_DELAY")).otherwise(None)), 2).alias("avg_delay_when_delayed"),
    ).orderBy(desc("on_time_rate"))

    result.show(15, truncate=False)
    return result


def analysis_2_airport_delay_ranking(df):
    """2. 机场延误排名（出发）"""
    print("\n" + "="*60)
    print("📊 分析 2: 机场延误排名（按起飞延误）")
    print("="*60)

    # 出发机场延误排名
    origin_delay = df.groupBy("ORIGIN").agg(
        count("*").alias("total_departures"),
        spark_round(avg("DEP_DELAY"), 2).alias("avg_dep_delay"),
        spark_round(
            avg(when(col("DEP_DELAY") > 15, 1).otherwise(0)) * 100, 2
        ).alias("dep_delay_rate"),
    ).orderBy(desc("avg_dep_delay"))

    print("-- 延误最严重的 10 个机场（出发）")
    origin_delay.show(10, truncate=False)

    return origin_delay


def analysis_3_time_slot_pattern(df):
    """3. 时段延误规律"""
    print("\n" + "="*60)
    print("📊 分析 3: 时段延误规律")
    print("="*60)

    result = df.groupBy("time_slot").agg(
        count("*").alias("total_flights"),
        spark_round(avg("ARR_DELAY"), 2).alias("avg_arr_delay"),
        spark_round(
            avg(when(col("is_delayed") == 1, 1).otherwise(0)) * 100, 2
        ).alias("delay_rate"),
    ).orderBy("time_slot")

    result.show(10, truncate=False)
    return result


def analysis_4_seasonal_pattern(df):
    """4. 季节/月度延误规律"""
    print("\n" + "="*60)
    print("📊 分析 4: 季节延误规律")
    print("="*60)

    result = df.groupBy("season").agg(
        count("*").alias("total_flights"),
        spark_round(avg("ARR_DELAY"), 2).alias("avg_arr_delay"),
        spark_round(
            avg(when(col("is_delayed") == 1, 1).otherwise(0)) * 100, 2
        ).alias("delay_rate"),
    ).orderBy("season")

    result.show(10, truncate=False)
    return result


def analysis_5_route_delay(df):
    """5. 热门航线准点率"""
    print("\n" + "="*60)
    print("📊 分析 5: 航线延误排名（Top 30 热门航线）")
    print("="*60)

    result = df.groupBy("ORIGIN", "DEST").agg(
        count("*").alias("total_flights"),
        spark_round(avg("ARR_DELAY"), 2).alias("avg_arr_delay"),
        spark_round(
            avg(when(col("is_delayed") == 1, 1).otherwise(0)) * 100, 2
        ).alias("delay_rate"),
    ).filter("total_flights >= 1000") \
     .orderBy(desc("total_flights"))

    result.show(20, truncate=False)
    return result


def analysis_6_monthly_trend(df):
    """6. 月度延误趋势"""
    print("\n" + "="*60)
    print("📊 分析 6: 月度延误趋势")
    print("="*60)

    result = df.groupBy("year", "month_num").agg(
        count("*").alias("total_flights"),
        spark_round(avg("ARR_DELAY"), 2).alias("avg_arr_delay"),
        spark_round(
            avg(when(col("is_delayed") == 1, 1).otherwise(0)) * 100, 2
        ).alias("delay_rate"),
    ).orderBy("year", "month_num")

    result.show(30, truncate=False)
    return result


if __name__ == "__main__":
    spark = create_spark_session()
    df = load_flights(spark)

    # 各维度分析
    r1 = analysis_1_carrier_on_time_performance(df)
    r2 = analysis_2_airport_delay_ranking(df)
    r3 = analysis_3_time_slot_pattern(df)
    r4 = analysis_4_seasonal_pattern(df)
    r5 = analysis_5_route_delay(df)
    r6 = analysis_6_monthly_trend(df)

    print("\n✅ 所有分析完成！")

    spark.stop()
