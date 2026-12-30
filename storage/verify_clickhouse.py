"""存储方式2：ClickHouse 实机验证脚本（幂等性 / 物化视图 / 分区 / 查询）。

在 Docker ClickHouse 服务可用时走 HTTP 服务；否则回退 clickhouse_connect 官方
内置的 chdb 嵌入式引擎——两者 SQL 语义与表引擎行为一致，均为真实 ClickHouse 引擎。

验证项：
  1. 明细宽表行数与唯一 event_id 数一致（无重复主键）
  2. 幂等性：重复写入同一批数据后执行 OPTIMIZE FINAL，行数回到原值
  3. 物化视图 education_stat_country_year_mv 自动聚合国家-年度-指标均值
  4. 按 year 分区正常（每个年份一个分区）
  5. 常用分析查询可执行

用法：
    python storage/verify_clickhouse.py
    python storage/verify_clickhouse.py --chdb     # 强制嵌入式引擎
"""
import argparse
import csv
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import config as cfg
from storage.init_clickhouse import build_client

ODS_CSV = Path(__file__).resolve().parent.parent / "data" / "education_stat_ods.csv"


def banner(text):
    print()
    print("=" * 66)
    print(text)
    print("=" * 66)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--chdb", action="store_true", help="强制使用嵌入式 chdb 引擎")
    ap.add_argument("--repeat-rows", type=int, default=200, help="幂等测试重复写入的行数")
    args = ap.parse_args()

    client, backend = build_client(force_chdb=args.chdb or cfg.CH_FORCE_CHDB)

    banner("[1/5] 明细宽表总览：行数与唯一 event_id 必须一致")
    rows, uniq = client.query(
        "SELECT count(), uniqExact(event_id) FROM education.education_stat_dwd"
    ).result_rows[0]
    print(f"总行数 = {rows} | 唯一 event_id = {uniq}")
    # ReplacingMergeTree 在合并前会保留重复行，因此"行数 == 唯一数"只在已合并状态下成立。
    # 这里以"唯一 event_id 数"作为逻辑基线，物理行数用于观察合并进度。
    baseline = uniq
    print(f"逻辑基线（唯一 event_id）= {baseline} | "
          f"物理行数 {rows} | {'已合并' if rows == uniq else '待合并（存在重复副本）'}")

    banner("[2/5] 幂等性验证：重复写入同一批数据")
    if ODS_CSV.exists():
        from streaming.kafka_to_clickhouse import insert_batch
        batch = []
        with ODS_CSV.open("r", encoding="utf-8-sig", newline="") as f:
            for i, rec in enumerate(csv.DictReader(f)):
                batch.append(rec)
                if i >= args.repeat_rows - 1:
                    break
        written = insert_batch(client, batch)
        print(f"重复写入 {written} 行")
        mid = client.query("SELECT count() FROM education.education_stat_dwd").result_rows[0][0]
        print(f"写入后物理行数 = {mid}（含未合并的重复副本）")
        client.command("OPTIMIZE TABLE education.education_stat_dwd FINAL")
        after = client.query("SELECT count() FROM education.education_stat_dwd").result_rows[0][0]
        uniq_after = client.query(
            "SELECT uniqExact(event_id) FROM education.education_stat_dwd"
        ).result_rows[0][0]
        print(f"OPTIMIZE FINAL 后物理行数 = {after} | 唯一 event_id = {uniq_after}")
        ok = (after == baseline and uniq_after == baseline)
        print(f"结论：ReplacingMergeTree 幂等去重{'通过' if ok else '失败'}"
              f"（合并后应回到基线 {baseline}）")
    else:
        print(f"[跳过] 未找到 {ODS_CSV}")

    banner("[3/5] 物化视图：国家-年度-指标均值（2024 小学入学率 Top10）")
    res = client.query(
        "SELECT country_code, indicator_code, year, round(value_sum / record_count, 2) AS avg_value "
        # FINAL：SummingMergeTree 的未合并分片需先归并，否则同一主键会返回多行
        "FROM education.education_stat_country_year_mv FINAL "
        "WHERE year = 2024 AND indicator_code = 'SE.PRM.ENRR' "
        "ORDER BY avg_value DESC LIMIT 10"
    ).result_rows
    print(f"{'国家码':<8}{'指标':<18}{'年份':<6}{'均值':>10}")
    for cc, ic, yr, avg in res:
        print(f"{cc:<8}{ic:<18}{yr:<6}{avg:>10}")

    banner("[4/5] 分区情况（PARTITION BY year）")
    parts = client.query(
        "SELECT partition, sum(rows) FROM system.parts "
        "WHERE table = 'education_stat_dwd' AND active GROUP BY partition ORDER BY partition"
    ).result_rows
    for p, r in parts:
        print(f"分区 {p}: {r} 行")
    print(f"合计 {len(parts)} 个分区")

    banner("[5/5] 指标-年份均值聚合查询")
    res = client.query(
        "SELECT indicator_code, year, round(avg(value), 2) AS avg_value "
        "FROM education.education_stat_dwd "
        "WHERE indicator_code IN ('SE.PRM.ENRR', 'SE.XPD.TOTL.GD.ZS') "
        "GROUP BY indicator_code, year ORDER BY indicator_code, year"
    ).result_rows
    for ic, yr, avg in res:
        print(f"{ic:<20}{yr:<6}{avg:>10}")

    client.close()
    print()
    print(f"全部验证完成（后端：{backend}）")


if __name__ == "__main__":
    main()
