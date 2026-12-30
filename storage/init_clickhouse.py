"""存储方式2：ClickHouse 建库建表（可执行版本）。

与 storage/clickhouse_init.sql 中的 DDL 保持一致：
- education_stat_dwd：ReplacingMergeTree(insert_time) 幂等去重，按 year 分区，
  ORDER BY (country_code, indicator_code, year, event_id)，TTL 10 年；
- education_stat_country_year_mv：物化视图，预计算国家-年度-指标聚合；
- education_stat_kafka：Kafka 引擎表 + Kafka -> DWD 物化视图（仅容器环境可用，
  嵌入式 chdb 无 Kafka 引擎，脚本会自动跳过）。

用法：
    python storage/init_clickhouse.py            # 自动选择后端（服务优先，chdb 兜底）
    python storage/init_clickhouse.py --chdb     # 强制使用嵌入式 chdb
"""
import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import config as cfg

DDL_MAIN = """
CREATE DATABASE IF NOT EXISTS education
"""

DDL_DWD = """
CREATE TABLE IF NOT EXISTS education.education_stat_dwd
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
TTL insert_time + INTERVAL 10 YEAR
"""

DDL_MV = """
CREATE MATERIALIZED VIEW IF NOT EXISTS education.education_stat_country_year_mv
ENGINE = SummingMergeTree
PARTITION BY year
ORDER BY (country_code, indicator_code, year) AS
SELECT
    country_code,
    indicator_code,
    year,
    count() AS record_count,
    sum(coalesce(value, 0)) AS value_sum
FROM education.education_stat_dwd
GROUP BY country_code, indicator_code, year
"""

DDL_KAFKA_TABLE = """
CREATE TABLE IF NOT EXISTS education.education_stat_kafka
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
    input_format_skip_unknown_fields = 1
"""

DDL_KAFKA_MV = """
CREATE MATERIALIZED VIEW IF NOT EXISTS education.education_stat_kafka_to_dwd_mv
TO education.education_stat_dwd AS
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
FROM education.education_stat_kafka
"""


def build_client(force_chdb: bool = False):
    """与 streaming/kafka_to_clickhouse.py 保持一致的后端选择逻辑。"""
    import clickhouse_connect

    if not force_chdb:
        try:
            client = clickhouse_connect.get_client(
                host=cfg.CH_HOST, port=cfg.CH_PORT, username=cfg.CH_USER, password=cfg.CH_PASSWORD
            )
            client.command("SELECT 1")
            print(f"[后端] ClickHouse 服务 http://{cfg.CH_HOST}:{cfg.CH_PORT}")
            return client, "http"
        except Exception as e:
            print(f"[后端] 服务不可用({type(e).__name__})，回退嵌入式 chdb")

    Path(cfg.CH_CHDB_PATH).mkdir(parents=True, exist_ok=True)
    client = clickhouse_connect.get_client(interface="chdb", path=cfg.CH_CHDB_PATH)
    print(f"[后端] 嵌入式 chdb 引擎 {cfg.CH_CHDB_PATH}")
    return client, "chdb"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--chdb", action="store_true", help="强制使用嵌入式 chdb 引擎")
    args = ap.parse_args()

    client, backend = build_client(force_chdb=args.chdb or cfg.CH_FORCE_CHDB)

    for label, ddl in (
        ("education 库", DDL_MAIN),
        ("education_stat_dwd 明细宽表", DDL_DWD),
        ("education_stat_country_year_mv 物化视图", DDL_MV),
    ):
        client.command(ddl)
        print(f"[OK] {label}")

    if backend == "http":
        for label, ddl in (
            ("education_stat_kafka Kafka 引擎表", DDL_KAFKA_TABLE),
            ("education_stat_kafka_to_dwd_mv 物化视图", DDL_KAFKA_MV),
        ):
            try:
                client.command(ddl)
                print(f"[OK] {label}")
            except Exception as e:
                print(f"[跳过] {label}：{e}")
    else:
        print("[跳过] Kafka 引擎表与 Kafka->DWD 物化视图（嵌入式引擎无 Kafka 引擎）")

    rows = client.query("SELECT count() FROM education.education_stat_dwd").result_rows[0][0]
    print(f"[校验] education.education_stat_dwd 当前行数 = {rows}")
    client.close()


if __name__ == "__main__":
    main()
