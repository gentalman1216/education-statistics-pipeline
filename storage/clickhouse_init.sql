-- 存储方式2：ClickHouse 列式 OLAP 分析存储
-- 宽表 + ReplacingMergeTree 幂等去重，按年份分区，按国家/指标排序
CREATE DATABASE IF NOT EXISTS education;

USE education;

CREATE TABLE IF NOT EXISTS education_stat_dwd
(
    event_id        String,
    country_code    LowCardinality(String),
    country_name    String,
    indicator_code  LowCardinality(String),
    indicator_name  String,
    year            UInt16,
    value           Nullable(Float64),
    unit            LowCardinality(String),
    batch_id        String,
    source          LowCardinality(String),
    collect_time    DateTime DEFAULT now(),
    insert_time     DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(insert_time)
PARTITION BY year
ORDER BY (country_code, indicator_code, year, event_id)
TTL insert_time + INTERVAL 10 YEAR;

-- 物化视图：预计算国家-年度维度的平均指标值（支撑交互式聚合与排行接口）
CREATE MATERIALIZED VIEW IF NOT EXISTS education_stat_country_year_mv
ENGINE = SummingMergeTree
PARTITION BY year
ORDER BY (country_code, indicator_code, year) AS
SELECT
    country_code,
    indicator_code,
    year,
    count() AS record_count,
    sum(coalesce(value, 0)) AS value_sum
FROM education_stat_dwd
GROUP BY country_code, indicator_code, year;

-- Kafka 引擎表：按任务书要求，直接消费 Kafka 主题 education-indicator-events 批量入库
CREATE TABLE IF NOT EXISTS education_stat_kafka
(
    event_id        String,
    country_code    String,
    country_name    String,
    indicator_code  String,
    indicator_name  String,
    year            UInt16,
    value           Nullable(Float64),
    batch_id        String,
    source          String,
    collect_time    String
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:9092',
    kafka_topic_list = 'education-indicator-events',
    kafka_group_name = 'ch_education_stat_group',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 1,
    kafka_skip_broken_messages = 10,
    input_format_skip_unknown_fields = 1;

-- 物化视图：Kafka 引擎表 -> education_stat_dwd 明细宽表（自动批量写入 + ReplacingMergeTree 幂等）
CREATE MATERIALIZED VIEW IF NOT EXISTS education_stat_kafka_to_dwd_mv
TO education_stat_dwd AS
SELECT
    event_id,
    country_code,
    country_name,
    indicator_code,
    indicator_name,
    toUInt16(year) AS year,
    toNullable(toFloat64(value)) AS value,
    '' AS unit,
    batch_id,
    source,
    now() AS collect_time,
    now() AS insert_time
FROM education_stat_kafka;

-- 冷热分层说明（Docker 单盘环境默认不启用，生产多卷时开启）：
-- 在 config.xml 定义 storage_policy hot_cold（hot 卷 SSD、cold 卷 HDD），
-- 再对 education_stat_dwd 追加 SETTINGS storage_policy = 'hot_cold'，
-- 配合 TTL insert_time + INTERVAL 90 DAY TO VOLUME 'cold', insert_time + INTERVAL 10 YEAR
-- 实现热数据近 90 天留 SSD、历史数据自动下沉 HDD、十年后过期删除。
-- 若 Kafka 引擎表不可用（如本机未起容器），可退回 Python 消费写入：
--   python streaming/kafka_to_clickhouse.py --from-csv data/education_stat_ods.csv

-- 常用查询示例
-- SELECT indicator_code, year, round(avg(value), 2) AS avg_value
-- FROM education_stat_dwd
-- WHERE indicator_code IN ('SE.PRM.ENRR', 'SE.XPD.TOTL.GD.ZS')
-- GROUP BY indicator_code, year ORDER BY indicator_code, year;
