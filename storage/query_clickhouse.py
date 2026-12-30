"""存储方式2 交付件：ClickHouse 多维筛选与排行查询。

两种查询形态：
  1) 多维筛选聚合（默认）：按 指标 ∈ 列表、年份区间、国家关键字 过滤明细宽表，
     输出「指标 × 年份」的均值、记录数与覆盖国家数；
  2) 排行查询（--top N）：指定指标与年份，走物化视图 education_stat_country_year_mv，
     输出均值最高的 N 个国家。

后端沿用 get_client()：Docker 里 8123 可达就是真实服务，否则自动回退嵌入式 chdb，
SQL 与表结构完全一致。

用法：
  python storage/query_clickhouse.py --indicator SE.PRM.ENRR,SE.SEC.ENRR --year-from 2018 --year-to 2024
  python storage/query_clickhouse.py --country China --year-from 2010 --year-to 2024
  python storage/query_clickhouse.py --top 10 --rank-indicator SE.PRM.ENRR --rank-year 2024
"""
import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import config as cfg  # noqa: E402
from streaming.kafka_to_clickhouse import get_client  # noqa: E402

DWD = "education.education_stat_dwd"
MV = "education.education_stat_country_year_mv"


def build_where(indicator: str, year_from: int, year_to: int, country: str = "") -> tuple[str, dict]:
    """拼装多维筛选 WHERE 条件（参数化，避免拼接注入）。"""
    clauses = ["year >= {yf:UInt16}", "year <= {yt:UInt16}"]
    params: dict = {"yf": int(year_from), "yt": int(year_to)}
    codes = [c.strip().upper() for c in indicator.split(",") if c.strip()]
    if codes:
        placeholders = []
        for i, code in enumerate(codes):
            key = f"ind{i}"
            placeholders.append("{" + key + ":String}")
            params[key] = code
        clauses.append(f"indicator_code IN ({', '.join(placeholders)})")
    if country:
        clauses.append("(positionCaseInsensitive(country_name, {kw:String}) > 0 "
                       "OR upper(country_code) = upper({kw:String}))")
        params["kw"] = country.strip()
    return " AND ".join(clauses), params


def query_aggregate(client, indicator: str, year_from: int, year_to: int,
                    country: str = "") -> tuple[list[str], list[tuple]]:
    """多维筛选聚合：指标 × 年份 的均值 / 记录数 / 覆盖国家数。"""
    where, params = build_where(indicator, year_from, year_to, country)
    sql = (
        "SELECT indicator_code, year, round(avg(value), 2) AS avg_value, "
        "count() AS records, uniqExact(country_code) AS countries "
        f"FROM {DWD} WHERE {where} "
        "GROUP BY indicator_code, year ORDER BY indicator_code, year"
    )
    rows = [tuple(r) for r in client.query(sql, parameters=params).result_rows]
    return ["indicator_code", "year", "avg_value", "records", "countries"], rows


def query_ranking(client, indicator: str, year: int, top: int = 10) -> tuple[list[str], list[tuple]]:
    """排行查询：走 SummingMergeTree 物化视图取 TopN，再回明细表补国家名。

    FINAL 用于合并物化视图尚未归并的分片，避免同一国家出现重复行。
    """
    sql = (
        "SELECT m.country_code AS country_code, "
        "round(m.value_sum / m.record_count, 2) AS avg_value, m.record_count AS records "
        f"FROM {MV} AS m FINAL "
        "WHERE m.indicator_code = {ind:String} AND m.year = {yr:UInt16} "
        "AND m.record_count > 0 "
        f"ORDER BY avg_value DESC LIMIT {int(top)}"
    )
    raw = [tuple(r) for r in client.query(
        sql, parameters={"ind": indicator.strip().upper(), "yr": int(year)}).result_rows]
    if not raw:
        return ["rank", "country_code", "country_name", "avg_value", "records"], []
    codes = ", ".join("'" + str(r[0]).replace("'", "") + "'" for r in raw)
    # 物化视图的 record_count 是「写入次数累加」，重跑会重复计数；真实记录数回明细表取
    info = {
        cc: (name, int(n))
        for cc, name, n in client.query(
            f"SELECT country_code, any(country_name), count() FROM {DWD} "
            f"WHERE country_code IN ({codes}) AND indicator_code = {{ind:String}} "
            f"AND year = {{yr:UInt16}} GROUP BY country_code",
            parameters={"ind": indicator.strip().upper(), "yr": int(year)}).result_rows
    }
    rows = [(i + 1, cc, info.get(cc, ("", 0))[0], float(avg), info.get(cc, ("", 0))[1])
            for i, (cc, avg, _n) in enumerate(raw)]
    return ["rank", "country_code", "country_name", "avg_value", "records"], rows


def print_table(headers: list[str], rows: list[tuple]) -> None:
    """按字符宽度对齐打印（国家名过长时截断，避免整行换行）。"""
    def clip(v, width):
        s = str(v)
        return s if len(s) <= width else s[: width - 1] + "…"

    body = [[clip(v, 30) for v in row] for row in rows]
    widths = [max(len(headers[i]), *(len(r[i]) for r in body)) if body else len(headers[i])
              for i in range(len(headers))]
    print("  ".join(h.ljust(widths[i]) for i, h in enumerate(headers)))
    print("  ".join("-" * widths[i] for i in range(len(headers))))
    for row in body:
        print("  ".join(str(v).ljust(widths[i]) for i, v in enumerate(row)))


def main():
    ap = argparse.ArgumentParser(description="ClickHouse 多维筛选与排行查询")
    ap.add_argument("--indicator", default=",".join(cfg.INDICATORS),
                    help="指标代码，逗号分隔；缺省为 config.py 的 6 个指标")
    ap.add_argument("--year-from", type=int, default=2010)
    ap.add_argument("--year-to", type=int, default=2024)
    ap.add_argument("--country", default="", help="国家关键字，匹配国家名（不区分大小写）或国家代码")
    ap.add_argument("--top", type=int, default=0, help="排行模式：输出 TopN 国家（需配合 --rank-*）")
    ap.add_argument("--rank-indicator", default="SE.PRM.ENRR")
    ap.add_argument("--rank-year", type=int, default=2024)
    args = ap.parse_args()

    client = get_client()
    try:
        if args.top > 0:
            headers, rows = query_ranking(client, args.rank_indicator, args.rank_year, args.top)
            print(f"\n== 排行查询：{args.rank_indicator} @ {args.rank_year} 年 Top{args.top}（物化视图）==")
        else:
            headers, rows = query_aggregate(client, args.indicator, args.year_from,
                                            args.year_to, args.country)
            cond = f"指标={args.indicator}"
            if args.country:
                cond += f" | 国家关键字={args.country}"
            cond += f" | 年份={args.year_from}-{args.year_to}"
            print(f"\n== 多维筛选聚合：{cond} ==")
        if not rows:
            print("（无匹配记录，请检查指标代码 / 年份区间 / 国家关键字）")
        else:
            print_table(headers, rows)
            print(f"\n共 {len(rows)} 行")
    finally:
        client.close()


if __name__ == "__main__":
    main()
