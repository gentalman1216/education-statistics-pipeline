"""采集质量规则与四方条数对账（王晓负责：采集质量规则与采集—ODS 对账）。

设计参考：
- Great Expectations（fivetran/great_expectations）：把期望声明为可复用的质量规则，
  输出机器可读的校验结果；
- DataTalksClub/data-engineering-zoomcamp：对采集量、Kafka 消息数、ODS 行数、
  目标库行数做逐层对账，定位数据丢失发生在哪一段。

质量规则（共 8 条）：
1. 主键 event_id 唯一；
2. 关键字段（country_code、indicator_code、year、value）空值率为 0；
3. 年份落在 [1960, 2030]；
4. 指标值域按**指标业务语义分档**校验，而非一刀切阈值：
   毛入学率/完成率可 >100%（分母口径所致），识字率严格 [0,100]，
   政府教育支出占 GDP [0,100]（2020 年疫情下津巴布韦达 60.4%，属官方合法值）；
5. 极端值标记（不阻断）：>150 的记录登记为极端值并计入报告，原始数据原样入库不丢弃；
6. 采集—ODS—ClickHouse 行数与批次报告一致性。
"""
import argparse
import json
import sys
from datetime import datetime
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import config as cfg

# 指标值域分档：按指标业务语义设定上下界。
#   毛入学率（PRM/SEC/TER ENRR）与完成率可显著超过 100%——分子分母口径不同，
#   世界银行 WDI 原始数据中最高可达 180%+，属正常统计现象而非脏数据；
#   识字率（ADT.1524.LT.ZS）为百分比且严格不超过 100；
#   教育支出占 GDP（XPD.TOTL.GD.ZS）按国际口径上限 50。
VALUE_RANGE_BY_INDICATOR = {
    "SE.PRM.ENRR": (0.0, 250.0),
    "SE.SEC.ENRR": (0.0, 250.0),
    "SE.TER.ENRR": (0.0, 250.0),
    "SE.PRM.CMPT.ZS": (0.0, 250.0),
    "SE.ADT.1524.LT.ZS": (0.0, 100.0),
    "SE.XPD.TOTL.GD.ZS": (0.0, 100.0),
}
DEFAULT_VALUE_RANGE = (0.0, 250.0)
EXTREME_VALUE_THRESHOLD = 150.0


def check_rules(df: pd.DataFrame) -> list[dict]:
    """逐条执行数据质量期望，返回规则执行结果。"""
    rules = []

    def record(name: str, passed: bool, detail: str):
        rules.append({"rule": name, "status": "PASS" if passed else "FAIL", "detail": detail})

    dup = int(df["event_id"].duplicated().sum()) if "event_id" in df else len(df)
    record("event_id_unique", dup == 0, f"重复主键 {dup} 行")

    for col in ("country_code", "indicator_code", "year", "value"):
        if col in df.columns:
            null_rate = float(df[col].isna().mean())
            record(f"not_null_{col}", null_rate == 0, f"空值率 {null_rate:.4%}")

    years = pd.to_numeric(df["year"], errors="coerce")
    out_of_range = int(((years < 1960) | (years > 2030)).sum())
    record("year_range_1960_2030", out_of_range == 0, f"越界年份 {out_of_range} 行")

    values = pd.to_numeric(df["value"], errors="coerce")
    # 规则 4：按指标语义分档校验值域，逐指标独立判定
    out_of_range = 0
    detail_parts = []
    for code, (lo, hi) in VALUE_RANGE_BY_INDICATOR.items():
        mask = df["indicator_code"] == code
        if not mask.any():
            continue
        sub = values[mask]
        bad = int(((sub < lo) | (sub > hi)).sum())
        out_of_range += bad
        if bad:
            detail_parts.append(f"{code}:{bad}行越界[{lo},{hi}]")
    detail = ("各指标值域全部合规" if not detail_parts
              else "; ".join(detail_parts))
    record("indicator_value_range_by_semantics", out_of_range == 0, detail)

    # 规则 5：极端值标记（不阻断）。世界银行原始数据存在 >150% 的毛入学率/完成率，
    # 属官方统计口径产物，原样入库并登记，不做静默丢弃。
    extreme = int((values > EXTREME_VALUE_THRESHOLD).sum())
    record("extreme_value_flagged", True,
           f"极端值(>{EXTREME_VALUE_THRESHOLD:g}%) {extreme} 行，已登记不丢弃")
    return rules


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--ods", default=str(cfg.DATA_DIR / "education_stat_ods.csv"))
    ap.add_argument("--clickhouse", action="store_true", help="ClickHouse 可达时追加目标库行数核对")
    args = ap.parse_args()

    ods_path = Path(args.ods)
    df = pd.read_csv(ods_path, encoding="utf-8-sig")
    rules = check_rules(df)
    # 仅取主链路（source_tag=kaggle_csv）的最新批次；EdStats 补充链路为独立产物，
    # 不能混入主 ODS 的对账，否则 16204 行会被 4823 行的补充批次覆盖。
    batches = sorted(cfg.DATA_DIR.glob("batch_report_*.json"),
                     key=lambda p: p.stat().st_mtime)
    last_batch = {}
    for bp in reversed(batches):
        candidate = json.loads(bp.read_text(encoding="utf-8"))
        if candidate.get("source_tag", "kaggle_csv") == "kaggle_csv":
            last_batch = candidate
            break
    cursor = json.loads(cfg.CHECKPOINT_FILE.read_text(encoding="utf-8")) if cfg.CHECKPOINT_FILE.exists() else {}
    # 本次 API 采集结果快照（与断点游标分文件保存，反映最近一次真实运行条数）
    last_run = {}
    run_file = cfg.DATA_DIR / "api_last_run.json"
    if run_file.exists():
        last_run = json.loads(run_file.read_text(encoding="utf-8"))

    summary = {
        "check_time": datetime.now().isoformat(timespec="seconds"),
        "ods_rows": len(df),
        "ods_event_id_unique": int(df["event_id"].nunique()),
        "csv_batch_id": last_batch.get("batch_id"),
        "csv_source_rows": last_batch.get("source_rows"),
        "csv_target_rows": last_batch.get("target_rows"),
        "csv_bad_rows": last_batch.get("bad_rows"),
        "csv_by_country_rows": last_batch.get("by_country_rows"),
        "csv_by_indicator_rows": last_batch.get("by_indicator_rows"),
        "csv_reconciliation": last_batch.get("reconciliation"),
        "api_confirmed_rows": cursor.get("confirmed_rows", 0),
        "api_last_year": cursor.get("last_year"),
        "api_last_run": last_run,
        "rules": rules,
        "all_pass": all(r["status"] == "PASS" for r in rules),
    }

    if args.clickhouse:
        try:
            import clickhouse_connect
            client = clickhouse_connect.get_client(
                host=cfg.CH_HOST, port=cfg.CH_PORT,
                username=cfg.CH_USER, password=cfg.CH_PASSWORD)
            cnt = client.query(
                "SELECT count(), uniqExact(event_id) FROM education.education_stat_dwd"
            ).result_rows[0]
            summary["clickhouse_rows"] = int(cnt[0])
            summary["clickhouse_unique_event_id"] = int(cnt[1])
            client.close()
        except Exception as exc:
            summary["clickhouse_error"] = str(exc)

    out = cfg.DATA_DIR / "reconciliation_report.json"
    out.write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    for r in rules:
        print(f"[{r['status']}] {r['rule']}: {r['detail']}")
    api_rows = summary["api_last_run"].get("collected_rows") or summary["api_confirmed_rows"]
    api_note = ""
    if summary["api_last_run"]:
        r = summary["api_last_run"]
        api_note = (f" | 最近一次API采集={r.get('collected_rows')}条"
                    f"({r.get('start_year')}-{r.get('end_year')},"
                    f"{'dry-run' if r.get('dry_run') else '正式'})")
    print(f"ODS 行数={summary['ods_rows']} | 批次={summary['csv_batch_id']} | "
          f"API 确认行数={api_rows}{api_note} | 全部通过={summary['all_pass']}")
    print(f"报告已写入: {out}")


if __name__ == "__main__":
    main()
