-- =====================================================
-- 航班延误分析 — Hive 建表语句
--
-- 运行方式:
--   hive -f hive_schema.sql
-- 或在 Spark 中执行:
--   spark.sql("源文件内容")
-- =====================================================

-- 创建数据库
CREATE DATABASE IF NOT EXISTS flight_db
COMMENT '航班延误分析项目数据库'
LOCATION 'hdfs:///user/hive/warehouse/flight_db';

USE flight_db;

-- =====================================================
-- 1. 核心表：航班信息（分区表 — 按年/月分区）
-- =====================================================
CREATE EXTERNAL TABLE IF NOT EXISTS flights (
    FL_DATE             DATE COMMENT '航班日期',
    OP_UNIQUE_CARRIER   STRING COMMENT '航司代码',
    ORIGIN              STRING COMMENT '起飞机场',
    DEST                STRING COMMENT '到达机场',
    CRS_DEP_TIME        INT COMMENT '计划起飞时间',
    DEP_TIME            INT COMMENT '实际起飞时间',
    DEP_DELAY           INT COMMENT '起飞延误(分钟)',
    CRS_ARR_TIME        INT COMMENT '计划到达时间',
    ARR_TIME            INT COMMENT '实际到达时间',
    ARR_DELAY           INT COMMENT '到达延误(分钟)',
    CANCELLED           INT COMMENT '是否取消(0/1)',
    DISTANCE            INT COMMENT '飞行距离(英里)',
    -- 衍生字段
    day_of_week         INT COMMENT '星期几(1=周日)',
    dep_hour            INT COMMENT '出发小时',
    time_slot           STRING COMMENT '时段分类',
    season              STRING COMMENT '季节',
    is_delayed          INT COMMENT '是否延误(0/1)',
    delay_level         STRING COMMENT '延误等级'
)
COMMENT '航班准点数据表 — 按年/月分区'
PARTITIONED BY (year INT, month_num INT)
STORED AS PARQUET
LOCATION 'hdfs:///user/project/flight/parquet'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- 修复分区元数据（第一次建表后执行）
-- MSCK REPAIR TABLE flights;

-- =====================================================
-- 2. 航司维度表
-- =====================================================
CREATE TABLE IF NOT EXISTS airlines (
    code    STRING COMMENT '航司代码',
    name    STRING COMMENT '航司全称',
    country STRING COMMENT '所属国家'
)
COMMENT '航空公司维度表'
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION 'hdfs:///user/project/flight/dim/airlines';

-- 插入航司数据
INSERT INTO airlines VALUES
    ('AA', 'American Airlines', '美国'),
    ('DL', 'Delta Air Lines', '美国'),
    ('UA', 'United Airlines', '美国'),
    ('WN', 'Southwest Airlines', '美国'),
    ('AS', 'Alaska Airlines', '美国'),
    ('B6', 'JetBlue Airways', '美国'),
    ('NK', 'Spirit Airlines', '美国'),
    ('F9', 'Frontier Airlines', '美国'),
    ('HA', 'Hawaiian Airlines', '美国'),
    ('OO', 'SkyWest Airlines', '美国');

-- =====================================================
-- 3. 机场维度表
-- =====================================================
CREATE TABLE IF NOT EXISTS airports (
    code    STRING COMMENT '机场三字码',
    name    STRING COMMENT '机场名称',
    city    STRING COMMENT '所在城市',
    state   STRING COMMENT '所在州'
)
COMMENT '机场维度表'
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION 'hdfs:///user/project/flight/dim/airports';

INSERT INTO airports VALUES
    ('ATL', 'Hartsfield-Jackson Atlanta International', 'Atlanta', 'GA'),
    ('DFW', 'Dallas/Fort Worth International', 'Dallas', 'TX'),
    ('DEN', 'Denver International', 'Denver', 'CO'),
    ('ORD', "O'Hare International", 'Chicago', 'IL'),
    ('LAX', 'Los Angeles International', 'Los Angeles', 'CA'),
    ('JFK', 'John F. Kennedy International', 'New York', 'NY'),
    ('LAS', 'McCarran International', 'Las Vegas', 'NV'),
    ('MCO', 'Orlando International', 'Orlando', 'FL'),
    ('SEA', 'Seattle-Tacoma International', 'Seattle', 'WA'),
    ('SFO', 'San Francisco International', 'San Francisco', 'CA');

-- =====================================================
-- 4. 分析结果表（存放统计结果，供可视化使用）
-- =====================================================
CREATE TABLE IF NOT EXISTS analysis_results (
    metric_name   STRING COMMENT '指标名称',
    dimension     STRING COMMENT '维度',
    dimension_val STRING COMMENT '维度值',
    metric_value  DOUBLE COMMENT '指标值',
    record_count  BIGINT COMMENT '记录数',
    analysis_date STRING COMMENT '分析日期'
)
COMMENT '多维分析结果表 — 供可视化查询'
STORED AS PARQUET
LOCATION 'hdfs:///user/project/flight/analysis/';

-- =====================================================
-- 5. 查询验证：建表后运行
-- =====================================================
-- USE flight_db;
-- SHOW TABLES;
-- SELECT COUNT(*) FROM flights;
-- SELECT year, month_num, COUNT(*) FROM flights GROUP BY year, month_num ORDER BY year, month_num;
