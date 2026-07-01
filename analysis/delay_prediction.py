"""
航班延误预测 — Spark MLlib 分类模型

目标：预测航班是否延误（到达延误 > 15 分钟）
模型：随机森林分类器
评估：准确率、精确率、召回率、F1、AUC

运行方式：
  spark-submit delay_prediction.py
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when
from pyspark.ml.feature import StringIndexer, VectorAssembler, StandardScaler
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator, MulticlassClassificationEvaluator
from pyspark.ml import Pipeline
from pyspark.ml.tuning import CrossValidator, ParamGridBuilder


def create_spark_session():
    return SparkSession.builder \
        .appName("FlightDelay_Prediction") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.hadoop.fs.defaultFS", "hdfs://localhost:9000") \
        .getOrCreate()


def load_and_prepare_data(spark):
    """从 Parquet 加载数据并准备特征"""
    print("[预测] 加载数据...")
    df = spark.read.parquet("hdfs://localhost:9000/user/project/flight/parquet/")
    df = df.select(
        "OP_UNIQUE_CARRIER", "ORIGIN", "DEST",
        "dep_hour", "month_num", "day_of_week",
        "DISTANCE", "is_delayed"
    ).filter(
        col("is_delayed").isNotNull()
    )

    # 采样加速（5% 约 30 万行，演示用）
    df = df.sample(fraction=0.05, seed=42)
    print(f"[预测] 加载数据: {df.count():,} 行")

    return df


def build_pipeline():
    """构建 ML Pipeline"""
    # 1. 对分类特征做 StringIndexer
    carrier_indexer = StringIndexer(
        inputCol="OP_UNIQUE_CARRIER",
        outputCol="carrier_idx",
        handleInvalid="keep"
    )
    origin_indexer = StringIndexer(
        inputCol="ORIGIN",
        outputCol="origin_idx",
        handleInvalid="keep"
    )
    dest_indexer = StringIndexer(
        inputCol="DEST",
        outputCol="dest_idx",
        handleInvalid="keep"
    )

    # 2. 合并特征向量
    assembler = VectorAssembler(
        inputCols=[
            "carrier_idx", "origin_idx", "dest_idx",
            "dep_hour", "month_num", "day_of_week", "DISTANCE"
        ],
        outputCol="raw_features"
    )

    # 3. 标准化
    scaler = StandardScaler(
        inputCol="raw_features",
        outputCol="features",
        withStd=True,
        withMean=True
    )

    # 4. 随机森林分类器
    rf = RandomForestClassifier(
        labelCol="is_delayed",
        featuresCol="features",
        numTrees=50,
        maxDepth=10,
        seed=42
    )

    pipeline = Pipeline(stages=[
        carrier_indexer,
        origin_indexer,
        dest_indexer,
        assembler,
        scaler,
        rf
    ])

    return pipeline


def evaluate_model(predictions):
    """模型评估"""
    print("\n" + "="*60)
    print("📊 模型评估结果")
    print("="*60)

    # 计算各项指标
    evaluator_acc = MulticlassClassificationEvaluator(
        labelCol="is_delayed", predictionCol="prediction", metricName="accuracy"
    )
    evaluator_f1 = MulticlassClassificationEvaluator(
        labelCol="is_delayed", predictionCol="prediction", metricName="f1"
    )
    evaluator_auc = BinaryClassificationEvaluator(
        labelCol="is_delayed", rawPredictionCol="rawPrediction", metricName="areaUnderROC"
    )

    accuracy = evaluator_acc.evaluate(predictions)
    f1 = evaluator_f1.evaluate(predictions)
    auc = evaluator_auc.evaluate(predictions)

    print(f"准确率 (Accuracy):  {accuracy:.4f} ({accuracy*100:.2f}%)")
    print(f"F1 分数:            {f1:.4f}")
    print(f"AUC (ROC 曲线下面积): {auc:.4f}")

    # 混淆矩阵
    cm = predictions.groupBy("is_delayed", "prediction").count().collect()
    print("\n混淆矩阵:")
    cm_sorted = sorted(cm, key=lambda x: (x["is_delayed"], x["prediction"]))
    for row in cm_sorted:
        print(f"  真实={int(row['is_delayed'])} 预测={int(row['prediction'])}: {row['count']:,}")

    # 精确率 & 召回率
    tp = predictions.filter(
        (col("is_delayed") == 1) & (col("prediction") == 1)
    ).count()
    fp = predictions.filter(
        (col("is_delayed") == 0) & (col("prediction") == 1)
    ).count()
    fn = predictions.filter(
        (col("is_delayed") == 1) & (col("prediction") == 0)
    ).count()

    precision = tp / (tp + fp) if (tp + fp) > 0 else 0
    recall = tp / (tp + fn) if (tp + fn) > 0 else 0
    f1_manual = 2 * precision * recall / (precision + recall) if (precision + recall) > 0 else 0

    print(f"\n精确率 (Precision):  {precision:.4f} ({precision*100:.2f}%)")
    print(f"召回率 (Recall):     {recall:.4f} ({recall*100:.2f}%)")

    return {
        "accuracy": accuracy,
        "f1": f1,
        "auc": auc,
        "precision": precision,
        "recall": recall
    }


def save_model(model, path="hdfs://localhost:9000/user/project/flight/model/delay_predictor"):
    """保存训练好的模型到 HDFS"""
    print(f"\n[预测] 保存模型到: {path}")
    model.write().overwrite().save(path)
    print("[预测] 模型保存完成")


if __name__ == "__main__":
    spark = create_spark_session()

    # 1. 加载数据
    data = load_and_prepare_data(spark)

    # 2. 划分训练/测试集
    train, test = data.randomSplit([0.8, 0.2], seed=42)
    print(f"[预测] 训练集: {train.count():,} 行")
    print(f"[预测] 测试集: {test.count():,} 行")

    # 3. 构建 Pipeline 并训练
    pipeline = build_pipeline()
    print("[预测] 开始训练模型...")
    model = pipeline.fit(train)
    print("[预测] 训练完成！")

    # 4. 预测测试集
    predictions = model.transform(test)

    # 5. 评估
    metrics = evaluate_model(predictions)

    # 6. 保存模型
    save_model(model)

    print("\n✅ 预测模型训练完成！")
    print("可视化端可加载模型进行在线预测")

    spark.stop()
