# HDFS 存储架构

## 目录结构

```
/01. 原始数据上传（在宿主机上操作）
hdfs dfs -mkdir -p /user/project/flight/raw
hdfs dfs -put /d/KS/flight-delay/data/raw/*.csv /user/project/flight/raw/

/02. 清洗后数据目录（由 ETL 脚本写入）
/user/project/flight/
├── raw/                   ← 原始 CSV 文件
│   └── flights_*.csv
├── cleaned/              ← 中间清洗结果
├── parquet/              ← 清洗后 Parquet（分区表）
│   ├── year=2023/
│   │   ├── month_num=1/
│   │   ├── month_num=2/
│   │   └── ...
│   ├── year=2024/
│   └── year=2025/
├── dim/                  ← 维度表
│   ├── airlines/
│   └── airports/
└── analysis/            ← 分析结果
    └── *.parquet
```

## HDFS 操作命令速查

```bash
# 创建目录
hdfs dfs -mkdir -p /user/project/flight/raw

# 上传本地文件到 HDFS
hdfs dfs -put ./data/raw/flights_2024_01.csv /user/project/flight/raw/

# 上传整个目录
hdfs dfs -put ./data/raw/*.csv /user/project/flight/raw/

# 查看 HDFS 文件
hdfs dfs -ls -R /user/project/flight/

# 查看文件大小
hdfs dfs -du -h /user/project/flight/

# 下载 HDFS 文件到本地
hdfs dfs -get /user/project/flight/cleaned/ ./data/cleaned/

# 删除
hdfs dfs -rm -r /user/project/flight/raw/
```

## 数据流

```
本地 CSV                              HDFS
(Windows 宿主机)                      (虚拟机集群)
    │                                     │
    │  hdfs dfs -put                       │
    ├────────────────────────────────────►  raw/
    │                                     │
    │  spark-submit etl.py                 │
    │  (Spark 读取 raw/ → 处理)            │
    │                                     ├── parquet/ (Parquet 分区表)
    │                                     ├── dim/      (维度表)
    │                                     └── analysis/ (分析结果)
```
