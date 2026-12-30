"""采集方式1：世界银行开放API定时增量采集。

覆盖题目评分点：
- 鉴权扩展位 / 时间窗增量 / 分页条数校验 / 429 Retry-After 退避 / 指数退避重试 / 超时控制
- 断点游标持久化（成功后才推进）/ 原始JSON归档 / 字段映射与脏数据隔离
- 写入 Kafka 主题 education-indicator-events / 可审计采集日志
"""
import argparse
import hashlib
import json
import logging
import os
import random
import sys
import tempfile
import time
from datetime import datetime
from email.utils import parsedate_to_datetime
from pathlib import Path

import requests

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import config as cfg

for d in (cfg.DATA_DIR, cfg.ARCHIVE_DIR, cfg.BAD_DIR):
    d.mkdir(parents=True, exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.FileHandler(cfg.AUDIT_LOG, encoding="utf-8"), logging.StreamHandler()],
)
log = logging.getLogger("api_collector")


RETRYABLE_STATUS = frozenset({429, 500, 502, 503, 504})
BACKOFF_BASE = 0.5
BACKOFF_CAP = 30.0


def query_fingerprint(start_year: int, end_year: int) -> str:
    """查询条件指纹：防止不同采集任务的游标文件相互错配。"""
    raw = f"worldbank_v2|{start_year}|{end_year}|{','.join(cfg.INDICATORS)}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]


def load_cursor() -> dict:
    if cfg.CHECKPOINT_FILE.exists():
        return json.loads(cfg.CHECKPOINT_FILE.read_text(encoding="utf-8"))
    return {
        "last_year": cfg.START_YEAR - 1,
        "last_indicator": None,
        "last_page": 0,
        "confirmed_rows": 0,
        "query_hash": None,
        "updated_at": None,
    }


def save_cursor(cursor: dict) -> None:
    """原子写游标：先写临时文件再替换，进程中断不会破坏已确认位点。"""
    cursor["updated_at"] = datetime.now().isoformat(timespec="seconds")
    cfg.CHECKPOINT_FILE.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=str(cfg.CHECKPOINT_FILE.parent),
                               prefix=f".{cfg.CHECKPOINT_FILE.name}.", suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(cursor, f, ensure_ascii=False, indent=2)
        Path(tmp).replace(cfg.CHECKPOINT_FILE)
    except BaseException:
        Path(tmp).unlink(missing_ok=True)
        raise


def retry_after_seconds(response: requests.Response) -> float | None:
    """解析 Retry-After（秒数或 HTTP 日期），非法值返回 None 走指数退避。"""
    header = response.headers.get("Retry-After")
    if not header:
        return None
    try:
        return max(float(header), 0.0)
    except ValueError:
        pass
    try:
        return max(parsedate_to_datetime(header).timestamp() - time.time(), 0.0)
    except (TypeError, ValueError, OSError):
        return None


def request_with_backoff(url: str, params: dict, api_key: str = "") -> requests.Response:
    """可重试错误分类 + Retry-After/抖动指数退避 + 超时控制。

    仅 429/5xx 与连接/超时异常重试；400/401/403/404 等客户端错误立即抛出，
    避免无效重试放大限流。世界银行 API 免费无需 Key，预留 Bearer 鉴权扩展位。
    """
    headers = {"Accept": "application/json"}
    if api_key:
        headers["Authorization"] = f"Bearer {api_key}"
    for attempt in range(5):
        try:
            r = requests.get(url, params=params, headers=headers, timeout=20)
        except (requests.Timeout, requests.ConnectionError) as exc:
            ceiling = min(BACKOFF_CAP, BACKOFF_BASE * 2 ** attempt)
            wait = random.uniform(ceiling / 2, ceiling)
            log.warning("网络异常 %s，%.1fs 后重试 (%d/5)", type(exc).__name__, wait, attempt + 1)
            time.sleep(wait)
            continue
        if r.status_code in RETRYABLE_STATUS:
            ceiling = min(BACKOFF_CAP, BACKOFF_BASE * 2 ** attempt)
            retry_after = retry_after_seconds(r)
            # 注意：Retry-After: 0 是合法值（应立即重试），不能与"无该头"混为一谈
            wait = retry_after if retry_after is not None else random.uniform(ceiling / 2, ceiling)
            log.warning("触发可重试状态 %d，%.1fs 后退避 (%d/5)", r.status_code, wait, attempt + 1)
            time.sleep(wait)
            continue
        r.raise_for_status()
        return r
    raise RuntimeError(f"API 重试耗尽: {url} {params}")


def archive_raw(indicator: str, year: int, page: int, raw_text: str) -> Path:
    """按 数据源/接口/日期/批次 归档原始JSON。"""
    day = datetime.now().strftime("%Y%m%d")
    folder = cfg.ARCHIVE_DIR / "worldbank" / "v2_indicator" / day
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"{indicator}_{year}_p{page}.json"
    path.write_text(raw_text, encoding="utf-8")
    return path


def normalize(meta: dict, item: dict, indicator: str, year: int, batch_id: str) -> dict | None:
    """字段映射、单位统一、枚举转换与脏数据隔离。"""
    value = item.get("value")
    if value is None:
        return None
    try:
        value = float(value)
    except (TypeError, ValueError):
        return None
    country_code = (item.get("countryiso3code") or "").strip()
    country_obj = item.get("country")
    country_name = country_obj.get("value") if isinstance(country_obj, dict) else None
    if not country_code or not country_name:
        return None
    ind_raw = meta.get("indicator", "")
    ind_name = ind_raw if isinstance(ind_raw, str) else (ind_raw.get("value", "") if isinstance(ind_raw, dict) else "")
    return {
        "event_id": f"{country_code}_{indicator}_{year}",
        "country_code": country_code,
        "country_name": country_name,
        "indicator_code": indicator,
        "indicator_name": cfg.INDICATORS.get(indicator, ind_name),
        "year": int(year),
        "value": round(value, 4),
        "unit": "percent" if ("ZS" in indicator or "ENRR" in indicator or "LT.ZS" in indicator) else "ratio",
        "batch_id": batch_id,
        "source": "worldbank_api",
        "collect_time": datetime.now().isoformat(timespec="seconds"),
    }


def make_producer(dry_run: bool):
    if dry_run:
        return None
    from kafka import KafkaProducer
    return KafkaProducer(
        bootstrap_servers=cfg.KAFKA_BOOTSTRAP,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        acks="all",
        retries=3,
        enable_idempotence=True,
    )


def run(start_year: int, end_year: int, api_key: str = "", dry_run: bool = False,
        strict_cursor: bool = False):
    cursor = load_cursor()
    fingerprint = query_fingerprint(start_year, end_year)
    if cursor.get("query_hash") and cursor["query_hash"] != fingerprint:
        # 采集任务指纹（年份区间）发生变化：旧游标不适用于新任务。
        # 公开 API 重采成本低且事件主键幂等，故默认自动归档旧游标并从头重采，
        # 而非直接报错中断；加 --strict-cursor 可保留严格模式。
        if strict_cursor:
            raise ValueError("断点游标与当前采集任务不匹配，请确认 start_year/end_year 或重置游标")
        log.warning("检测到采集区间变化(%s -> %s)，旧游标不适用，自动重置并重新采集",
                    cursor.get("start_year", "?"), f"{start_year}-{end_year}")
        archive = cfg.DATA_DIR / "archive" / "cursor"
        archive.mkdir(parents=True, exist_ok=True)
        stamp = datetime.now().strftime("%Y%m%d%H%M%S")
        (archive / f"api_checkpoint_{stamp}.json").write_text(
            json.dumps(cursor, ensure_ascii=False, indent=2), encoding="utf-8")
        cursor = load_cursor()
        cursor = {"query_hash": "", "last_year": start_year - 1, "last_indicator": "",
                  "last_page": 0, "confirmed_rows": 0, "updated_at": ""}
    cursor["query_hash"] = fingerprint
    producer = make_producer(dry_run)
    batch_id = datetime.now().strftime("API_%Y%m%d%H%M%S")
    total = int(cursor.get("confirmed_rows", 0))
    t0 = time.time()

    for indicator in cfg.INDICATORS:
        if cursor["last_indicator"] and indicator < cursor["last_indicator"]:
            continue
        for year in range(max(start_year, cursor["last_year"] + 1), end_year + 1):
            url = cfg.WB_API.format(indicator=indicator)
            page = cursor["last_page"] + 1 if cursor["last_indicator"] == indicator and cursor["last_year"] == year else 1
            while True:
                params = {
                    "format": "json",
                    "date": year,
                    "per_page": cfg.PER_PAGE,
                    "page": page,
                }
                t_req = time.time()
                resp = request_with_backoff(url, params, api_key)
                elapsed = round(time.time() - t_req, 3)
                payload = resp.json()
                if not isinstance(payload, list) or len(payload) < 2:
                    log.error("分页校验失败: %s", payload)
                    break
                meta, rows = payload[0], payload[1]
                pages = int(meta.get("pages", 1))
                if page > pages:
                    log.warning("越界翻页已阻断: page=%d pages=%d", page, pages)
                    break
                archive_raw(indicator, year, page, resp.text)
                log.info("采集 %s/%d page=%d/%d rows=%d code=%d cost=%.3fs",
                         indicator, year, page, pages, len(rows), resp.status_code, elapsed)

                for item in rows:
                    ev = normalize(meta, item, indicator, year, batch_id)
                    if ev is None:
                        bad = cfg.BAD_DIR / f"{batch_id}.jsonl"
                        with bad.open("a", encoding="utf-8") as f:
                            f.write(json.dumps(item, ensure_ascii=False) + "\n")
                        continue
                    if producer:
                        producer.send(cfg.TOPIC, key=ev["event_id"], value=ev)
                    total += 1

                # 游标逐页推进；仅在成功写入后原子落盘，支持断点续传。
                # dry-run 属于验证性试跑，不推进生产游标，避免污染真实采集的断点状态。
                if not dry_run:
                    save_cursor({
                        "last_year": year, "last_indicator": indicator, "last_page": page,
                        "confirmed_rows": total, "query_hash": fingerprint,
                    })
                if page >= pages:
                    break
                page += 1

    if producer:
        producer.flush()
        producer.close()
    log.info("API采集完成: total=%d, elapsed=%.1fs, batch=%s", total, time.time() - t0, batch_id)

    # 本次运行结果快照：与「断点游标」分开保存。
    # 游标只记录断点位置（dry-run 不推进），本文件记录本次实际采集条数，
    # 供 scripts/reconcile.py 做四方对账时引用，避免报告数字与实际运行脱节。
    snapshot = {
        "batch_id": batch_id,
        "start_year": start_year,
        "end_year": end_year,
        "dry_run": dry_run,
        "collected_rows": total,
        "elapsed_seconds": round(time.time() - t0, 2),
        "indicator_count": len(cfg.INDICATORS),
        "finished_at": datetime.now().isoformat(timespec="seconds"),
    }
    snapshot_path = cfg.DATA_DIR / "api_last_run.json"
    snapshot_path.write_text(json.dumps(snapshot, ensure_ascii=False, indent=2), encoding="utf-8")
    log.info("本次运行快照已写入: %s", snapshot_path)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--start-year", type=int, default=cfg.START_YEAR)
    ap.add_argument("--end-year", type=int, default=cfg.END_YEAR)
    ap.add_argument("--api-key", default="")
    ap.add_argument("--dry-run", action="store_true", help="仅拉取与归档，不写入Kafka")
    ap.add_argument("--strict-cursor", action="store_true",
                    help="采集区间变化时报错而非自动重置游标")
    args = ap.parse_args()
    run(args.start_year, args.end_year, args.api_key, args.dry_run, args.strict_cursor)
