"""世界银行 EdStats 官方离线数据包适配器（采集方式2 补充数据源）。

背景：世界银行 EdStats（Education Statistics）是 Kaggle 教育统计数据集的官方原始来源，
由 5 个 CSV + 1 个 Excel 组成。本脚本只把主表 EdStatsData.csv 作为采集方式2 的
离线批量输入，并关联 EdStatsCountry / EdStatsSeries / EdStatsFootNote 三张元数据表，
输出一份与现有 csv_importer.py 完全同构的筛选宽表，再复用其校验、宽转长、脏数据隔离
与批次对账链路。

设计要点：
- 流式读取（csv.reader 逐行处理），312 MB / 886,930 行不会整表载入内存；
- 自动探测目标指标在 2010–2024 区间内最后一个存在真实观测值的年份（2019 版止于 2016），
  避免把空的预测列当成数据引入；
- 输出到独立文件 data/edstats/ 与 data/edstats_ods.csv，不覆盖主链路产物。
"""
import argparse
import csv
import json
import logging
import sys
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import config as cfg
import csv_importer as imp

csv.field_size_limit(10_000_000)

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger("edstats_adapter")

DEFAULT_SRC = Path("D:/迅雷下载/35/edstats-csv-zip-32-mb-")
TARGETS = set(cfg.INDICATORS.keys())
DIM_COLS = ["Country Name", "Country Code", "Indicator Name", "Indicator Code"]


def scan_data(data_csv: Path, start_year: int, end_year: int):
    """流式扫描主表，返回 (年份列索引表, 各年非空值计数, 总行数, 命中行数)。"""
    with data_csv.open("r", encoding="utf-8-sig", newline="") as f:
        r = csv.reader(f)
        header = next(r)
        year_idx = {int(c): i for i, c in enumerate(header) if c.strip().isdigit()
                    and start_year <= int(c) <= end_year}
        if not year_idx:
            raise ValueError(f"EdStatsData.csv 未找到 {start_year}-{end_year} 年列")
        counts = {y: 0 for y in year_idx}
        total_rows = 0
        target_rows = 0
        for row in r:
            total_rows += 1
            if len(row) < 4 or row[3] not in TARGETS:
                continue
            target_rows += 1
            for y, i in year_idx.items():
                if i < len(row) and row[i].strip():
                    counts[y] += 1
    return year_idx, counts, total_rows, target_rows


def extract_selected(data_csv: Path, out_csv: Path, years: list[int], year_idx: dict[int, int]) -> int:
    """流式筛选目标指标与目标年份，写出与 Education Statistics.csv 同构的宽表。"""
    out_csv.parent.mkdir(parents=True, exist_ok=True)
    written = 0
    with data_csv.open("r", encoding="utf-8-sig", newline="") as fin, \
            out_csv.open("w", encoding="utf-8-sig", newline="") as fout:
        r = csv.reader(fin)
        next(r)  # 跳过表头行
        w = csv.writer(fout, quoting=csv.QUOTE_MINIMAL)
        w.writerow(DIM_COLS + [str(y) for y in years])
        for row in r:
            if len(row) < 4 or row[3] not in TARGETS:
                continue
            w.writerow([row[0], row[1], row[2], row[3]] + [row[year_idx[y]] for y in years])
            written += 1
    return written


def metadata_report(src_dir: Path, years: list[int], counts: dict[int, int],
                    total_rows: int, target_rows: int, selected_csv: Path) -> dict:
    """关联 3 张元数据表，生成可写入报告的数据源说明。"""
    country_n = series_hits = footnote_n = 0
    series_defs = {}
    country_file = src_dir / "EdStatsCountry.csv"
    series_file = src_dir / "EdStatsSeries.csv"
    footnote_file = src_dir / "EdStatsFootNote.csv"

    if country_file.exists():
        with country_file.open("r", encoding="utf-8-sig", newline="") as f:
            country_n = sum(1 for _ in csv.reader(f)) - 1
    if series_file.exists():
        with series_file.open("r", encoding="utf-8-sig", newline="") as f:
            for row in csv.DictReader(f):
                if row.get("Series Code") in TARGETS:
                    series_hits += 1
                    series_defs[row["Series Code"]] = row.get("Indicator Name", "")
    if footnote_file.exists():
        year_set = {f"YR{y}" for y in years}
        with footnote_file.open("r", encoding="utf-8-sig", newline="") as f:
            for row in csv.reader(f):
                if len(row) >= 3 and row[1] in TARGETS and row[2] in year_set:
                    footnote_n += 1

    valid_years = [y for y in years if counts.get(y, 0) > 0]
    return {
        "dataset": "World Bank EdStats (2019 release, official source of Kaggle Education Statistics)",
        "source_dir": str(src_dir),
        "data_table": "EdStatsData.csv",
        "metadata_tables": ["EdStatsCountry.csv", "EdStatsSeries.csv", "EdStatsFootNote.csv",
                            "EdStatsCountry-Series.csv"],
        "source_data_rows": total_rows,
        "target_indicator_rows": target_rows,
        "selected_year_window": [years[0], years[-1]],
        "last_year_with_observations": max(valid_years) if valid_years else None,
        "valid_values_by_year": counts,
        "country_dimension_rows": country_n,
        "indicator_definitions_matched": series_hits,
        "indicator_definitions": series_defs,
        "footnotes_in_window": footnote_n,
        "selected_wide_csv": str(selected_csv),
        "generated_at": datetime.now().isoformat(timespec="seconds"),
    }


def run(src_dir: Path, start_year: int = 2010, end_year: int = 2024):
    data_csv = src_dir / "EdStatsData.csv"
    if not data_csv.exists():
        raise FileNotFoundError(f"未找到主数据表: {data_csv}")

    log.info("流式扫描 EdStatsData.csv（312 MB，不整表载入内存）…")
    year_idx, counts, total_rows, target_rows = scan_data(data_csv, start_year, end_year)
    valid_years = sorted(y for y, n in counts.items() if n > 0)
    if not valid_years:
        raise RuntimeError(f"{start_year}-{end_year} 区间内无任何真实观测值")
    # 取连续窗口 [start_year, 最后一个有效年]，保留空年份供脏数据隔离演示
    years = list(range(start_year, max(valid_years) + 1))
    log.info("源行=%d，目标指标行=%d，真实观测年份 %d-%d（共 %d 年）",
             total_rows, target_rows, valid_years[0], valid_years[-1], len(years))

    out_dir = cfg.DATA_DIR / "edstats"
    selected_csv = out_dir / f"EdStats_Selected_{years[0]}_{years[-1]}.csv"
    written = extract_selected(data_csv, selected_csv, years, year_idx)
    log.info("筛选宽表写出: %s（%d 行 × %d 列）", selected_csv.name, written, len(years) + 4)

    meta = metadata_report(src_dir, years, counts, total_rows, target_rows, selected_csv)
    meta_path = out_dir / "edstats_metadata_report.json"
    imp.atomic_write_text(meta_path, json.dumps(meta, ensure_ascii=False, indent=2))

    # 复用主链路导入器（独立输出文件，不覆盖主 ODS 与批次报告）
    imp.run(selected_csv, out_name="edstats_ods.csv", source_tag="edstats_official",
            min_year=start_year)

    print("\n=== EdStats 补充链路完成 ===")
    print(f"  源主表: {data_csv}")
    print(f"  筛选宽表: {selected_csv} ({written} 行, {years[0]}-{years[-1]})")
    print(f"  元数据报告: {meta_path}")
    print(f"  国家维表 {meta['country_dimension_rows']} 行 | 指标定义命中 "
          f"{meta['indicator_definitions_matched']} 条 | 窗口内脚注 {meta['footnotes_in_window']} 条")
    print(f"  ODS 输出: {cfg.DATA_DIR / 'edstats_ods.csv'}（未覆盖主链路 education_stat_ods.csv）")


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description="世界银行 EdStats 官方离线数据包适配器")
    ap.add_argument("--src-dir", default=str(DEFAULT_SRC), help="edstats-csv-zip-32-mb- 目录")
    ap.add_argument("--start-year", type=int, default=2010)
    ap.add_argument("--end-year", type=int, default=2024)
    args = ap.parse_args()
    run(Path(args.src_dir), args.start_year, args.end_year)
