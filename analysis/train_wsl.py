"""
航班延误预测 — 纯 Spark 分布式训练
全链路: Spark Core (HDFS读) + Spark SQL (特征工程) + Spark MLlib (随机森林)

运行: spark-submit /mnt/d/KS/flight-delay/analysis/train_wsl.py
"""

import os
import sys
import json
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, lit
from pyspark.ml.feature import StringIndexer, VectorAssembler
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml import Pipeline
from pyspark.ml.evaluation import BinaryClassificationEvaluator, MulticlassClassificationEvaluator

# === 配置 ===
HDFS_CSV_DIR = "hdfs://localhost:9000/user/project/flight/raw/csv"
MODEL_DIR = "/mnt/d/KS/flight-delay/visualization/model"
MODEL_PATH = os.path.join(MODEL_DIR, "spark_model")
META_PATH = os.path.join(MODEL_DIR, "spark_metadata.json")

# 读取时只取需要的列
KEEP_COLS = [
    "FlightDate", "Reporting_Airline", "Origin", "Dest",
    "CRSDepTime", "ArrDelay", "Cancelled", "Distance",
    "Month", "DayOfWeek",
]


def main():
    print("=" * 55)
    print("  [Spark Core] 航班延误预测 — 纯 Spark 全链路训练")
    print("  Spark Core (HDFS) + Spark SQL (特征) + Spark MLlib (RF)")
    print("=" * 55)

    spark = SparkSession.builder \
        .appName("FlightDelay_FullSpark") \
        .master("local[4]") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.parquet.compression.codec", "snappy") \
        .config("spark.sql.shuffle.partitions", "8") \
        .getOrCreate()

    # =====================================================================
    # 1. Spark Core: 从 HDFS 分布式读取 CSV
    # =====================================================================
    print("\n[1/6] Spark Core: 从 HDFS 读取原始数据...")
    df = spark.read \
        .option("header", "true") \
        .option("inferSchema", "true") \
        .option("mode", "PERMISSIVE") \
        .csv(HDFS_CSV_DIR)

    # 只保留需要的列（减少 shuffle 数据量）
    cols_available = [c for c in KEEP_COLS if c in df.columns]
    df = df.select(*cols_available)

    n_raw = df.count()
    print(f"  HDFS 路径: {HDFS_CSV_DIR}")
    print(f"  读取完成: {n_raw:,} 行, {len(cols_available)} 列")
    # 采样 25%（内存限制），确保覆盖全年 12 个月
    df = df.sample(fraction=0.25, seed=42)
    print(f"  采样后: {df.count():,} 行（25%）")

    # =====================================================================
    # 2. Spark SQL: 数据清洗
    # =====================================================================
    print("\n[2/6] Spark SQL: 数据清洗...")

    # 取消航班 → 延误置 0
    df = df.withColumn("ArrDelay",
        when(col("Cancelled") == 1, lit(0)).otherwise(col("ArrDelay")))

    # 过滤异常：延误 ±24h 内、距离 > 0、空值丢弃
    df = df.filter(
        col("ArrDelay").between(-1440, 1440) &
        col("Distance").isNotNull() &
        (col("Distance") > 0) &
        col("Origin").isNotNull() &
        col("Dest").isNotNull() &
        col("Reporting_Airline").isNotNull()
    )

    n_clean = df.count()
    print(f"  清洗后: {n_clean:,} 行 (移除 {n_raw - n_clean:,})")

    # =====================================================================
    # 3. Spark SQL: 特征工程
    # =====================================================================
    print("\n[3/6] Spark SQL: 特征工程...")

    # 出发小时
    df = df.withColumn("dep_hour", (col("CRSDepTime") / 100).cast("int"))
    df = df.withColumn("dep_hour",
        when(col("dep_hour") > 23, lit(23)).otherwise(col("dep_hour")))

    # 时段分桶（4 桶）
    df = df.withColumn("time_slot",
        when(col("dep_hour") < 6, lit("凌晨"))
        .when(col("dep_hour") < 12, lit("上午"))
        .when(col("dep_hour") < 18, lit("下午"))
        .otherwise(lit("晚间")))

    # 季节
    df = df.withColumn("season",
        when(col("Month").isin([3, 4, 5]), lit("春季"))
        .when(col("Month").isin([6, 7, 8]), lit("夏季"))
        .when(col("Month").isin([9, 10, 11]), lit("秋季"))
        .otherwise(lit("冬季")))

    # 是否周末
    df = df.withColumn("is_weekend",
        when(col("DayOfWeek").isin([1, 7]), lit(1)).otherwise(lit(0)))

    # 标签：到达延误 > 15 分钟或取消
    df = df.withColumn("label",
        when((col("ArrDelay") > 15) | (col("Cancelled") == 1), 1.0).otherwise(0.0))

    delay_rate = df.filter(col("label") == 1.0).count() / df.count() * 100
    print(f"  特征工程完成: {len(df.columns)} 列")
    print(f"  延误率: {delay_rate:.1f}%")

    # 类别权重（Spark MLlib 需要）— 用 SQL 统计
    n_total = df.count()
    n_delayed = df.filter(col("label") == 1.0).count()
    weight_ratio = (n_total - n_delayed) / n_delayed if n_delayed > 0 else 1.0
    df = df.withColumn("class_weight",
        when(col("label") == 1.0, lit(weight_ratio)).otherwise(lit(1.0)))
    print(f"  类别权重: 准点=1.0, 延误={weight_ratio:.2f}")

    # =====================================================================
    # 4. Spark MLlib: 特征 Pipeline
    # =====================================================================
    print("\n[4/6] Spark MLlib: 构建特征 Pipeline...")

    cat_cols = ["Reporting_Airline", "Origin", "Dest", "time_slot", "season"]
    indexers = [
        StringIndexer(inputCol=c, outputCol=c + "_idx", handleInvalid="keep")
        for c in cat_cols
    ]

    feature_cols = [c + "_idx" for c in cat_cols] + [
        "dep_hour", "Distance", "Month", "DayOfWeek", "is_weekend"
    ]
    assembler = VectorAssembler(inputCols=feature_cols, outputCol="features")

    # =====================================================================
    # 5. Spark MLlib: 随机森林训练
    # =====================================================================
    print("\n[5/6] Spark MLlib: 训练随机森林 (n=50, depth=10)...")

    rf = RandomForestClassifier(
        labelCol="label",
        featuresCol="features",
        weightCol="class_weight",
        numTrees=50,
        maxDepth=10,
        maxBins=500,
        seed=42,
    )

    pipeline = Pipeline(stages=indexers + [assembler, rf])

    # 划分训练/测试
    train, test = df.randomSplit([0.8, 0.2], seed=42)
    print(f"  训练集: {train.count():,} 行")
    print(f"  测试集: {test.count():,} 行")

    # 训练
    model = pipeline.fit(train)
    print("  训练完成!")

    # =====================================================================
    # 6. 评估 + 保存
    # =====================================================================
    print("\n[6/6] 模型评估...")
    preds = model.transform(test)

    # 评估指标
    evaluator_acc = MulticlassClassificationEvaluator(
        labelCol="label", predictionCol="prediction", metricName="accuracy")
    evaluator_f1 = MulticlassClassificationEvaluator(
        labelCol="label", predictionCol="prediction", metricName="f1")
    evaluator_auc = BinaryClassificationEvaluator(
        labelCol="label", rawPredictionCol="rawPrediction", metricName="areaUnderROC")

    accuracy = evaluator_acc.evaluate(preds)
    f1 = evaluator_f1.evaluate(preds)
    auc = evaluator_auc.evaluate(preds)

    tp = preds.filter((col("label") == 1.0) & (col("prediction") == 1.0)).count()
    fp = preds.filter((col("label") == 0.0) & (col("prediction") == 1.0)).count()
    fn = preds.filter((col("label") == 1.0) & (col("prediction") == 0.0)).count()
    tn = preds.filter((col("label") == 0.0) & (col("prediction") == 0.0)).count()
    precision = tp / (tp + fp) if (tp + fp) > 0 else 0.0
    recall = tp / (tp + fn) if (tp + fn) > 0 else 0.0

    print(f"  {'='*40}")
    print(f"  准确率 (Accuracy):  {accuracy:.4f} ({accuracy*100:.2f}%)")
    print(f"  精确率 (Precision): {precision:.4f} ({precision*100:.2f}%)")
    print(f"  召回率 (Recall):    {recall:.4f} ({recall*100:.2f}%)")
    print(f"  F1 分数:            {f1:.4f}")
    print(f"  AUC:                {auc:.4f}")
    print(f"  {'='*40}")
    print(f"  混淆矩阵:")
    print(f"    TN={tn:>8,}  FP={fp:>8,}")
    print(f"    FN={fn:>8,}  TP={tp:>8,}")

    # 特征重要性
    rf_model = model.stages[-1]
    importance = sorted(zip(feature_cols, rf_model.featureImportances),
                        key=lambda x: x[1], reverse=True)
    print("\n  特征重要性 (Spark MLlib):")
    for name, imp in importance:
        print(f"    {name:30s}: {imp:.4f}")

    # 保存到本地
    os.makedirs(MODEL_DIR, exist_ok=True)
    model.write().overwrite().save("file://" + MODEL_PATH)
    print(f"\n  模型保存: {MODEL_PATH}")

    metrics = {
        "accuracy": round(accuracy, 4),
        "precision": round(precision, 4),
        "recall": round(recall, 4),
        "f1": round(f1, 4),
        "auc": round(auc, 4),
        "training_records": n_clean,
        "delay_rate": round(delay_rate, 2),
        "feature_importance": {n: round(v, 4) for n, v in importance},
    }
    with open(META_PATH, "w", encoding="utf-8") as f:
        json.dump(metrics, f, ensure_ascii=False, indent=2)
    print(f"  评估指标: {META_PATH}")

    spark.stop()
    print(f"\n{'='*55}")
    print("  Spark Core + Spark SQL + Spark MLlib 全链路完成!")
    print(f"{'='*55}")


if __name__ == "__main__":
    main()
