"""Kafka -> ClickHouse 双写消费者（存储方式2：列式OLAP宽表）。

两种运行方式：
1) 默认：消费 Kafka 主题 education-indicator-events，按 event_id 幂等写入 ClickHouse；
2) --from-csv：直接把离线导入生成的 education_stat_ods.csv 写入 ClickHouse（无需 Kafka 的最短验证路径）。
"""
import argparse
import csv
import json
import logging
import sys
from datetime import datetime
from pathlib import Path

import clickhouse_connect

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import config as cfg

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger("kafka_to_ch")

COLUMNS = ["event_id", "country_code", "country_name", "indicator_code",
           "indicator_name", "year", "value", "unit", "batch_id", "source", "collect_time"]
TABLE = "education.education_stat_dwd"


def to_datetime(raw) -> datetime | None:
    """把 ODS 中的 ISO 时间串解析为 datetime（ClickHouse DateTime 列要求原生时间类型）。

    支持 'YYYY-MM-DDTHH:MM:SS'、'YYYY-MM-DD HH:MM:SS' 与 'YYYY-MM-DD'；
    空值或无法解析时返回 None，交由 ClickHouse 侧 DEFAULT now() 处理。
    """
    if raw in (None, ""):
        return None
    if isinstance(raw, datetime):
        return raw
    text = str(raw).strip().replace("T", " ")
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d"):
        try:
            return datetime.strptime(text, fmt)
        except ValueError:
            continue
    return None


def get_client():
    """获取 ClickHouse 客户端。

    优先连接 Docker 中运行的 ClickHouse 服务（HTTP 8123）；
    若服务未就绪，则自动回退到 clickhouse_connect 官方内置的 chdb 嵌入式引擎，
    两条路径使用完全相同的 SQL 与表结构，便于无容器环境下的实机验证。
    """
    if not cfg.CH_FORCE_CHDB:
        try:
            client = clickhouse_connect.get_client(
                host=cfg.CH_HOST, port=cfg.CH_PORT, username=cfg.CH_USER, password=cfg.CH_PASSWORD
            )
            client.command("SELECT 1")
            log.info("已连接 ClickHouse 服务: http://%s:%s", cfg.CH_HOST, cfg.CH_PORT)
            return client
        except Exception as e:
            log.warning("ClickHouse 服务不可用(%s)，回退到嵌入式 chdb 引擎", type(e).__name__)

    Path(cfg.CH_CHDB_PATH).mkdir(parents=True, exist_ok=True)
    client = clickhouse_connect.get_client(interface="chdb", path=cfg.CH_CHDB_PATH)
    log.info("已连接嵌入式 chdb 引擎: %s", cfg.CH_CHDB_PATH)
    return client


def to_row(rec: dict) -> tuple:
    return (
        str(rec.get("event_id", "")),
        str(rec.get("country_code", "")),
        str(rec.get("country_name", "")),
        str(rec.get("indicator_code", "")),
        str(rec.get("indicator_name", "")),
        int(rec.get("year", 0)),
        float(rec["value"]) if rec.get("value") not in (None, "") else None,
        str(rec.get("unit", "percent")),
        str(rec.get("batch_id", "")),
        str(rec.get("source", "")),
        to_datetime(rec.get("collect_time")),
    )


def insert_batch(client, records: list[dict]):
    rows = [to_row(r) for r in records if r.get("event_id") and r.get("country_code")]
    if rows:
        client.insert(TABLE, rows, column_names=COLUMNS)
    return len(rows)


def run_from_csv(path: Path, batch_size: int = 500, truncate: bool = False):
    client = get_client()
    if truncate:
        # 离线导入语义为"以本次批次为准"：先清空明细表，避免重复执行时累积历史副本。
        client.command("TRUNCATE TABLE IF EXISTS education.education_stat_dwd")
        log.info("已清空 education.education_stat_dwd（truncate 模式）")
    total = 0
    buf = []
    with path.open("r", encoding="utf-8-sig", newline="") as f:
        for rec in csv.DictReader(f):
            buf.append(rec)
            if len(buf) >= batch_size:
                total += insert_batch(client, buf)
                buf.clear()
    if buf:
        total += insert_batch(client, buf)
    log.info("CSV -> ClickHouse 完成: 写入 %d 行", total)
    cnt = client.query(f"SELECT count(), uniqExact(event_id) FROM {TABLE}").result_rows[0]
    log.info("ClickHouse 表校验: 总行数=%d, 唯一event_id=%d", cnt[0], cnt[1])
    client.close()


def run_kafka_group():
    from kafka import KafkaConsumer
    client = get_client()
    consumer = KafkaConsumer(
        cfg.TOPIC,
        bootstrap_servers=cfg.KAFKA_BOOTSTRAP,
        group_id="edu-ch-sink",
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        consumer_timeout_ms=15000,
    )
    buf, total = [], 0
    for msg in consumer:
        buf.append(msg.value)
        if len(buf) >= 500:
            total += insert_batch(client, buf)
            consumer.commit()
            buf.clear()
    if buf:
        total += insert_batch(client, buf)
        consumer.commit()
    log.info("Kafka -> ClickHouse 完成: 写入 %d 行", total)
    consumer.close()
    client.close()


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--from-csv", default="", help="直接从ODS CSV导入ClickHouse")
    ap.add_argument("--truncate", action="store_true", help="导入前清空目标表（离线批次重跑用）")
    ap.add_argument("--once", action="store_true", help="Kafka消费一轮后退出")
    args = ap.parse_args()
    if args.from_csv:
        run_from_csv(Path(args.from_csv), truncate=args.truncate)
    else:
        run_kafka_group()
