"""
航班延误预测 — Spark MLlib 分布式训练
符合课程要求：核心环节使用 Spark MLlib + Spark SQL + Spark Core

运行方式:
  spark-submit train_model.py
  或: python train_model.py（自动启动本地 Spark）

输出:
  ../visualization/model/spark_model/  (PipelineModel)
  ../visualization/model/spark_metadata.json  (评估指标)
"""

import os
import sys
import json
import numpy as np
import zipfile
import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, when, lit, round as spark_round, avg, count
)
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType
from pyspark.ml.feature import StringIndexer, VectorAssembler
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml import Pipeline
from pyspark.ml.evaluation import BinaryClassificationEvaluator, MulticlassClassificationEvaluator

# === 配置 ===
RAW_DIR = os.path.join(os.path.dirname(__file__), "../data/raw")
MODEL_DIR = os.path.join(os.path.dirname(__file__), "../visualization/model")
MODEL_PATH = os.path.join(MODEL_DIR, "spark_model")
META_PATH = os.path.join(MODEL_DIR, "spark_metadata.json")

MONTHS = [1, 2, 3]  # 1-3月 164万条

# BTS 原始列（只取需要的）
USE_COLS = [
    "FlightDate", "Reporting_Airline", "Origin", "Dest",
    "CRSDepTime", "DepDelay", "ArrDelay",
    "Cancelled", "Distance", "Month", "DayOfWeek",
]


def create_spark():
    """创建 SparkSession — 本地模式"""
    import sys
    # Windows 上明确指定 Python 路径
    python_path = sys.executable
    os.environ["PYSPARK_PYTHON"] = python_path
    os.environ["PYSPARK_DRIVER_PYTHON"] = python_path
    os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"

    return SparkSession.builder \
        .appName("FlightDelay_MLlib") \
        .master("local[4]") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.driver.memory", "4g") \
        .config("spark.sql.parquet.compression.codec", "snappy") \
        .config("spark.pyspark.python", python_path) \
        .config("spark.pyspark.driver.python", python_path) \
        .config("spark.sql.shuffle.partitions", "4") \
        .config("spark.python.worker.reuse", "false") \
        .config("spark.sql.legacy.timeParserPolicy", "LEGACY") \
        .getOrCreate()


def load_data_pandas():
    """用 pandas 加载 + 类型转换（避免 Spark 直接 cast 字符串的问题）"""
    chunks = []
    for m in MONTHS:
        zip_path = os.path.join(
            RAW_DIR,
            f"On_Time_Reporting_Carrier_On_Time_Performance_1987_present_2025_{m}.zip"
        )
        print(f"  读取: {os.path.basename(zip_path)}")
        with zipfile.ZipFile(zip_path) as z:
            csv_name = [n for n in z.namelist() if n.endswith(".csv")][0]
            pdf = pd.read_csv(z.open(csv_name), dtype=str, low_memory=False, usecols=USE_COLS)
        chunks.append(pdf)

    pdf = pd.concat(chunks, ignore_index=True)
    print(f"  合并: {len(pdf):,} 行")

    # pandas 层做类型转换（比 Spark cast 更宽容）
    for c in ["DepDelay", "ArrDelay", "Cancelled", "Distance", "CRSDepTime", "Month", "DayOfWeek"]:
        pdf[c] = pd.to_numeric(pdf[c], errors="coerce")

    # 取消航班 → 延误置 0
    pdf.loc[pdf["Cancelled"] == 1, ["DepDelay", "ArrDelay"]] = 0

    # 过滤异常值
    pdf = pdf[pdf["ArrDelay"].between(-1440, 1440)]
    pdf = pdf[pdf["Distance"] > 0]
    pdf = pdf.dropna(subset=["ArrDelay", "Distance", "DepDelay", "Month", "Origin", "Dest"])

    print(f"  清洗后: {len(pdf):,} 行")

    return pdf


def main():
    print("=" * 55)
    print("  Spark MLlib 航班延误预测 — 分布式训练")
    print("=" * 55)

    # 1. 加载 + 清洗（pandas 层处理，兼容 Windows）
    print("\n[1/6] Spark Core: 加载并清洗数据...")
    spark = create_spark()
    pdf = load_data_pandas()
    n_clean = len(pdf)

    # pandas 层做完特征工程
    pdf["dep_hour"] = (pdf["CRSDepTime"] / 100).astype(int)
    pdf.loc[pdf["dep_hour"] > 23, "dep_hour"] = 23

    # 时段分桶
    pdf["time_slot"] = pd.cut(
        pdf["dep_hour"],
        bins=[-1, 6, 12, 18, 24],
        labels=["凌晨", "上午", "下午", "晚间"])
    # 季节
    pdf["season"] = np.select(
        [pdf["Month"].isin([3,4,5]), pdf["Month"].isin([6,7,8]),
         pdf["Month"].isin([9,10,11])],
        ["春季", "夏季", "秋季"], default="冬季")
    # 是否周末
    pdf["is_weekend"] = pdf["DayOfWeek"].isin([1, 7]).astype(int)
    # 标签
    pdf["label"] = ((pdf["ArrDelay"] > 15) | (pdf["Cancelled"] == 1)).astype(int)

    delay_rate = pdf["label"].mean() * 100
    print(f"  延误率: {delay_rate:.1f}%")

    # pandas → Spark DataFrame（进入分布式处理，统一列名）
    pdf["time_slot"] = pdf["time_slot"].astype(str)  # pd.cut 产生 Categorical，转 str
    pdf.rename(columns={
        "Reporting_Airline": "carrier",
        "Origin": "origin",
        "Dest": "dest",
        "Month": "month",
        "DayOfWeek": "day_of_week",
        "Distance": "Distance",
    }, inplace=True)
    spark.conf.set("spark.sql.execution.arrow.pyspark.enabled", "false")
    spark.conf.set("spark.sql.execution.arrow.maxRecordsPerBatch", "50000")
    sdf = spark.createDataFrame(pdf)
    pdf = None  # 释放内存
    print(f"  进入 Spark 分布式: {sdf.count():,} 行")

    # 3. Spark MLlib: 特征工程 Pipeline
    print("\n[3/6] Spark MLlib: 构建特征 Pipeline...")

    # 类别特征 → StringIndexer
    cat_cols = ["carrier", "origin", "dest", "time_slot", "season"]
    indexers = [
        StringIndexer(inputCol=c, outputCol=c + "_idx", handleInvalid="keep")
        for c in cat_cols
    ]

    # 合并特征向量
    feature_cols = [c + "_idx" for c in cat_cols] + [
        "dep_hour", "Distance", "month", "day_of_week", "is_weekend"
    ]
    assembler = VectorAssembler(inputCols=feature_cols, outputCol="features")

    # 4. Spark MLlib: 随机森林
    print("\n[4/6] Spark MLlib: 训练随机森林 (n=50, depth=10)...")

    rf = RandomForestClassifier(
        labelCol="label",
        featuresCol="features",
        numTrees=50,
        maxDepth=10,
        maxBins=500,  # origin 有 333 个机场，需覆盖
        seed=42,
    )

    # 合并成完整 Pipeline
    pipeline = Pipeline(stages=indexers + [assembler, rf])

    # 划分训练/测试（Spark 方式）
    train, test = sdf.randomSplit([0.8, 0.2], seed=42)
    print(f"  训练集: {train.count():,}")
    print(f"  测试集: {test.count():,}")

    # 训练
    model = pipeline.fit(train)
    print("  训练完成!")

    # 5. 评估
    print("\n[5/6] Spark MLlib: 模型评估...")
    preds = model.transform(test)

    # 准确率 & F1
    evaluator_acc = MulticlassClassificationEvaluator(
        labelCol="label", predictionCol="prediction", metricName="accuracy"
    )
    evaluator_f1 = MulticlassClassificationEvaluator(
        labelCol="label", predictionCol="prediction", metricName="f1"
    )
    evaluator_auc = BinaryClassificationEvaluator(
        labelCol="label", rawPredictionCol="rawPrediction", metricName="areaUnderROC"
    )

    accuracy = evaluator_acc.evaluate(preds)
    f1 = evaluator_f1.evaluate(preds)
    auc = evaluator_auc.evaluate(preds)

    # 精确率 & 召回率
    tp = preds.filter((col("label") == 1) & (col("prediction") == 1)).count()
    fp = preds.filter((col("label") == 0) & (col("prediction") == 1)).count()
    fn = preds.filter((col("label") == 1) & (col("prediction") == 0)).count()
    tn = preds.filter((col("label") == 0) & (col("prediction") == 0)).count()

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

    # 6. 保存模型 + 元数据
    print("\n[6/6] 保存模型...")

    # 保存 Spark PipelineModel
    os.makedirs(MODEL_DIR, exist_ok=True)
    model.write().overwrite().save(MODEL_PATH)
    print(f"  Spark PipelineModel: {MODEL_PATH}")

    # 保存评估指标（供仪表盘加载）
    metrics = {
        "accuracy": round(accuracy, 4),
        "precision": round(precision, 4),
        "recall": round(recall, 4),
        "f1": round(f1, 4),
        "auc": round(auc, 4),
        "training_records": n_clean,
        "feature_importance": {n: round(v, 4) for n, v in importance},
    }
    with open(META_PATH, "w", encoding="utf-8") as f:
        json.dump(metrics, f, ensure_ascii=False, indent=2)
    print(f"  评估指标: {META_PATH}")
    print(f"\n{'='*55}")
    print("  Spark MLlib 训练完成!")
    print(f"{'='*55}")

    spark.stop()


if __name__ == "__main__":
    main()
