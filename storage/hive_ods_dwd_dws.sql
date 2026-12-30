-- 存储方式1：HDFS 数据湖 + Hive 数仓（ODS / DWD / DWS 三层）
-- 在 HiveServer2 执行：beeline -u jdbc:hive2://localhost:10000 -f storage/hive_ods_dwd_dws.sql

CREATE DATABASE IF NOT EXISTS education;
USE education;

-- ODS 原始层：外部表映射 HDFS 目录，保留采集批次号与入库时间，支持按批次重跑
CREATE EXTERNAL TABLE IF NOT EXISTS education_stat_ods (
    event_id        STRING,
    country_code    STRING,
    country_name    STRING,
    indicator_code  STRING,
    indicator_name  STRING,
    year            INT,
    value           DOUBLE,
    batch_id        STRING,
    source          STRING,
    collect_time    STRING
)
PARTITIONED BY (dt STRING)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/user/hive/warehouse/education.db/education_stat_ods'
TBLPROPERTIES ('skip.header.line.count'='1');

-- DWD 明细层：去重、空值处理、异常值过滤、编码统一、维度退化，Parquet 列式压缩
CREATE TABLE IF NOT EXISTS education_stat_dwd (
    event_id        STRING,
    country_code    STRING,
    country_name    STRING,
    indicator_code  STRING,
    indicator_name  STRING,
    year            INT,
    value           DOUBLE,
    batch_id        STRING,
    source          STRING,
    collect_time    STRING
)
PARTITIONED BY (dt STRING)
STORED AS PARQUET;

INSERT OVERWRITE TABLE education_stat_dwd PARTITION (dt='${bizdate}')
SELECT
    event_id,
    upper(trim(country_code))       AS country_code,
    trim(country_name)              AS country_name,
    upper(trim(indicator_code))     AS indicator_code,
    trim(indicator_name)            AS indicator_name,
    year,
    value,
    batch_id,
    source,
    collect_time
FROM education_stat_ods
WHERE dt = '${bizdate}'
  AND country_code IS NOT NULL AND country_code <> ''
  AND indicator_code IS NOT NULL AND indicator_code <> ''
  AND year BETWEEN 1960 AND 2100
  AND value IS NOT NULL
GROUP BY event_id, upper(trim(country_code)), trim(country_name),
         upper(trim(indicator_code)), trim(indicator_name), year, value,
         batch_id, source, collect_time;

-- DWS 汇总层：按国家-指标-年份主题聚合，供可视化与数据集市出口
CREATE TABLE IF NOT EXISTS education_stat_dws_country_year (
    country_code    STRING,
    country_name    STRING,
    indicator_code  STRING,
    indicator_name  STRING,
    year            INT,
    avg_value       DOUBLE,
    record_count    BIGINT
)
PARTITIONED BY (dt STRING)
STORED AS PARQUET;

INSERT OVERWRITE TABLE education_stat_dws_country_year PARTITION (dt='${bizdate}')
SELECT country_code, max(country_name), indicator_code, max(indicator_name),
       year, round(avg(value), 4), count(1)
FROM education_stat_dwd
WHERE dt = '${bizdate}'
GROUP BY country_code, indicator_code, year;

-- 质量校验：行数波动、空值率、主键唯一性
SELECT 'ods_rows' AS metric, count(1) AS val FROM education_stat_ods WHERE dt='${bizdate}'
UNION ALL
SELECT 'dwd_rows', count(1) FROM education_stat_dwd WHERE dt='${bizdate}'
UNION ALL
SELECT 'dwd_null_value', count(1) FROM education_stat_dwd WHERE dt='${bizdate}' AND value IS NULL
UNION ALL
SELECT 'dwd_dup_event', count(1) - count(DISTINCT event_id) FROM education_stat_dwd WHERE dt='${bizdate}';
