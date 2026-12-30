"""复现并演示「带前置说明行的 CSV」解析问题及修复方式（只读，不改动数据）。

世界银行官方批量包在表头之前带有 Data Source / Last Updated Date 等说明行，
说明行的列数与数据行不一致，直接 pandas.read_csv 会抛 ParserError。
csv_importer.read_wide_table 会逐行探测含 4 个必需字段名的表头行，
再用 skiprows 重新读取，跳过行数记入批次报告的 skipped_meta_rows。

用法：
    python scripts/demo_preamble_header.py
"""
import csv
import sys
import tempfile
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from collector.csv_importer import read_wide_table  # noqa: E402

SRC = Path(__file__).resolve().parent.parent / "data" / "kaggle_raw" / "Education Statistics.csv"


def main():
    sample = pd.read_csv(SRC, nrows=6, dtype=str).fillna("")
    tmp = Path(tempfile.mkdtemp()) / "wb_preamble.csv"
    with tmp.open("w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(["Data Source", "World Development Indicators", ""])
        w.writerow(["Last Updated Date", "2026-12-28", ""])
        w.writerow(list(sample.columns))
        for row in sample.itertuples(index=False):
            w.writerow(list(row))

    print("== 1) 直接 pandas.read_csv 解析带说明行的 CSV ==")
    try:
        pd.read_csv(tmp, encoding="utf-8-sig")
        print("解析成功（未复现问题）")
    except pd.errors.ParserError as e:
        print("ParserError:", str(e).splitlines()[0])

    print("== 2) 使用 csv_importer.read_wide_table 自动定位表头 ==")
    df, skipped = read_wide_table(tmp, "utf-8-sig")
    print(f"skipped_meta_rows={skipped} rows={len(df)} cols={len(df.columns)} "
          f"first_year={df.columns[4]}")


if __name__ == "__main__":
    main()
