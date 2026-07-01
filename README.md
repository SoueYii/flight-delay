# 航班延误分析与预测 ✈️

**河北环境工程学院 · 分布式计算课程设计 · 第 11 组**

基于美国交通统计局（BTS）**700 万条**全年航班数据，使用 **Apache Spark** 全链路分布式处理：数据采集 → HDFS 存储 → Spark ETL 清洗 → Spark SQL 多维分析 → Spark MLlib 随机森林预测 → Streamlit 可视化。

---

## 项目目录结构

```
flight-delay/
├── README.md                              ← 本文件
├── docs/                                  ← 文档
│   ├── 选题说明.md                        ← 6/22 阶段作业一
│   ├── 阶段作业二_预处理与清洗.md          ← 6/23 阶段作业二
│   ├── 阶段作业三_存储与管理.md            ← 6/24 阶段作业三
│   ├── 阶段作业四_挖掘与分析.md            ← 6/26 阶段作业四
│   ├── 项目报告.md                        ← 完整项目报告
│   ├── 11组.pptx                          ← 答辩 PPT
│   ├── gen_ppt.py                         ← PPT 生成脚本
│   └── 答辩讲稿分工.md                   ← 答辩分工与讲稿
│
├── data/                                  ← 数据
│   ├── raw/                               ← BTS 原始 CSV zip (12个月)
│   ├── cleaned/                           ← Spark 清洗后 Parquet（Spark 运行时生成）
│   └── sample/                            ← 样例数据（手动生成）
│
├── preprocessing/                         ← 分布式预处理（Spark Core + SQL）
│   └── etl.py                             ← Spark ETL 清洗 + 特征工程
│
├── storage/                               ← 存储
│   ├── hive_schema.sql                    ← Hive 分区表 DDL
│   └── hdfs_setup.md                      ← HDFS 部署说明
│
├── analysis/                              ← 分布式分析（Spark SQL + MLlib）
│   ├── spark_analysis.py                  ← Spark SQL 六维度分析
│   ├── train_wsl.py                       ← Spark 全链路训练（Core+SQL+MLlib）
│   ├── delay_prediction.py                ← MLlib 预测（旧版参考）
│   └── train_model.py                     ← sklearn 训练（课程辅助参考）
│
├── visualization/                         ← 可视化（Streamlit）
│   ├── app.py                             ← 交互式仪表盘（5页）
│   ├── model/                             ← Spark PipelineModel
│   │   ├── spark_model/                   ← PipelineModel（50棵树）
│   │   └── spark_metadata.json            ← 评估指标
│   └── data/                              ← 分析结果 CSV
│       ├── carrier_data.csv               ← 航司维度
│       ├── airport_data.csv               ← 机场维度
│       ├── time_data.csv                  ← 时段维度
│       ├── season_data.csv                ← 季节维度
│       └── monthly_data.csv               ← 月度趋势
│
```

## 数据规模

| 指标 | 数值 |
|:-----|:-----|
| 时间范围 | 2025 年 1 月 - 12 月（全年） |
| 原始记录数 | ~7,001,619 条 |
| 原始数据量 | ~3.1 GB（12 个 CSV 文件） |
| HDFS 存储 | 25+ blocks（128 MB/block） |
| 涉及航司 | 14 家 |
| 涉及机场 | 333+ |

## 技术栈

| 层级 | 技术 | 版本 |
|:-----|:-----|:----:|
| 分布式计算 | **Apache Spark (PySpark)** | 3.5.8 / 4.1.2 |
| 分布式存储 | **HDFS** | 3.3.6 |
| 数据仓库 | **Hive**（分区表） | 3.3.6 |
| 机器学习 | **Spark MLlib** 随机森林 | 50 棵树 + 类别权重 |
| 可视化 | **Streamlit + Plotly** | 最新 |
| 开发环境 | WSL2 Ubuntu 26.04 + Windows 11 | Java 8 / Python 3.14 |

## 分布式框架使用说明

| 组件 | 项目中的位置 | 作用 |
|:-----|:------------|:-----|
| **Spark Core** | `train_wsl.py` 第 47-65 行 | `spark.read.csv("hdfs://...")` 从 HDFS 分布式读取 |
| **Spark SQL** | `train_wsl.py` 第 68-130 行 | `filter`/`withColumn`/`when` 特征工程 + 类别权重 |
| **Spark MLlib** | `train_wsl.py` 第 134-175 行 | `StringIndexer` → `VectorAssembler` → `RandomForest` Pipeline |
| **HDFS** | WSL `jps` → NameNode+DataNode | 原始 CSV + Parquet 分布式存储 |
| **Hive** | `hive_schema.sql` | 按 year/month 分区，Parquet + Snappy |

## 模型评估结果

| 指标 | 值 |
|:-----|:----:|
| 准确率 (Accuracy) | 58.89% |
| 精确率 (Precision) | 28.14% |
| **召回率 (Recall)** | **64.35%** |
| F1 分数 | 39.15% |
| AUC | 0.655 |
| 训练记录数 | 1,641,537 条 |
| 数据延误率 | 20.57% |

特征重要性（前 10）：

| 特征 | 重要性 |
|:-----|:------:|
| 出发时刻 (dep_hour) | 0.254 |
| 航司 (Reporting_Airline_idx) | 0.147 |
| 出发机场 (Origin_idx) | 0.126 |
| 飞行距离 (Distance) | 0.097 |
| 星期几 (DayOfWeek) | 0.096 |
| 到达机场 (Dest_idx) | 0.090 |
| 时段编号 (time_slot_idx) | 0.066 |
| 是否周末 (is_weekend) | 0.051 |
| 月份 (Month) | 0.048 |
| 季节 (season_idx) | 0.027 |

## 启动仪表盘

```bash
streamlit run D:/KS/flight-delay/visualization/app.py
# 访问 http://localhost:8501
```

## 数据来源

- **美国交通统计局 (BTS)**：https://www.transtats.bts.gov/DL_SelectFields.aspx
- **数据集**：On-Time Performance 2025 全年（12 个月）
- **数据量**：约 700 万条，原始 CSV ~3.1 GB

## 人员分工

| 姓名 | 角色 | 工作内容 | 核心技术 |
|:-----|:-----|:---------|:---------|
| **张智博（组长）** | 架构 + MLlib | 系统架构、MLlib 随机森林训练、Pipeline 构建 | Spark MLlib |
| **梅宇哲** | HDFS 存储管理 | HDFS 上传管理、数据合规说明 | hdfs dfs |
| **魏庆昊** | ETL + Hive | Spark 清洗、Hive 分区建表 | Spark Core + Hive |
| **李梓浩** | SQL 分析 | Spark SQL 多维分析、模型评估验证 | Spark SQL |
| **张岩** | 可视化 + 报告 | Streamlit 仪表盘、报告、PPT | Streamlit |

## 提交材料清单

| # | 材料 | 位置 |
|:-:|:-----|:-----|
| 1 | 分组与选题信息 | `docs/选题说明.md` |
| 2 | 阶段作业与过程记录 | `docs/阶段作业二~四.md` + `analysis/` |
| 3 | 完整源代码 + README | 全目录 + 本文件 |
| 4 | 数据与来源说明 | README + `docs/选题说明.md` |
| 5 | 项目报告 | `docs/项目报告.md` (24KB) |
| 6 | 答辩 PPT | `docs/11组.pptx` |
| 7 | 演示材料 | `visualization/app.py` + `model/spark_model/` |

## 课设时间线

| 日期 | 阶段 | 产出 |
|:----:|:----:|:-----|
| **6/22 周一** | ① 选题+采集 | 选题确定、12月数据下载、HDFS上传 |
| **6/23 周二** | ② 预处理 | Spark ETL 清洗、缺失值/异常值处理、特征工程 |
| **6/24 周三** | ③ 存储+分析 | Hive 分区表、Spark SQL 6维度分析 |
| **6/25 周四** | 自主联调 | 仪表盘美化（taste-skill）、模型权重调优 |
| **6/26 周五** | ④ 挖掘 | MLlib 随机森林（召回率 64.35%） |
| **6/27 周六** | 自主 | 完善报告 + PPT + 答辩讲稿分工 |
| **6/28 周日** | **⑤ 答辩** | 项目展示 + PPT 答辩 |
