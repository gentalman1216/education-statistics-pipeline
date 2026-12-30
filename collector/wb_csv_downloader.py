"""采集方式2 数据源准备：从世界银行官方 CSV 批量下载包获取真实教育统计宽表。

背景与选型依据：
- 题目要求「离线批量同步与公开数据集导入」。Kaggle 上 theworldbank/education-statistics
  需要注册登录才能下载，页面元素常变动，脚本化不可靠；
- 世界银行官方提供完全等价的 CSV 批量下载包（downloadformat=csv），免登录、免 Key、
  内容与 Kaggle 数据集同源同构（同一套 WDI 指标导出），更适合自动化采集；
- 下载包为 ZIP，内含三类文件：
    API_<指标>_DS2_en_csv_v2_*.csv     —— 宽表主数据（Country Name / Country Code /
                                        Indicator Name / Indicator Code / 1960..2024）
    Metadata_Country_*.csv            —— 国家维度元数据
    Metadata_Indicator_*.csv          —— 指标维度元数据
- 主数据文件前 4 行为说明行（Data Source / Last Updated Date 等），真正的表头在
  第 5 行；本脚本定位表头行并只保留目标年份列，输出与 Kaggle 版本同构的干净宽表，
  供 collector/csv_importer.py 直接做 Schema 校验与宽转长。

幂等性：同一指标已存在归档文件时默认跳过（--force 可强制重下），
重复执行不产生重复数据，也不破坏已有归档。
"""
import argparse
import csv
import io
import logging
import sys
import time
import zipfile
from pathlib import Path

import requests

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import config as cfg

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger("wb_csv_downloader")

CSV_BUNDLE_URL = "https://api.worldbank.org/v2/en/indicator/{indicator}?downloadformat=csv"
RAW_DIR = cfg.DATA_DIR / "kaggle_raw"
ARCHIVE = cfg.ARCHIVE_DIR / "kaggle" / "education-statistics"
BASE_COLUMNS = ["Country Name", "Country Code", "Indicator Name", "Indicator Code"]
OUT_NAME = "Education Statistics.csv"


def request_with_retry(url: str, retries: int = 5, timeout: int = 90) -> requests.Response:
    """带指数退避的 GET：世界银行批量包为异步生成，偶发 404/超时需重试。"""
    last_err = None
    for attempt in range(1, retries + 1):
        try:
            resp = requests.get(url, timeout=timeout)
            if resp.status_code == 200 and resp.content[:2] == b"PK":
                return resp
            last_err = f"HTTP {resp.status_code}, {len(resp.content)} bytes"
        except Exception as exc:  # noqa: BLE001 - 网络异常统一重试
            last_err = f"{type(exc).__name__}: {exc}"
        wait = min(2 ** attempt, 30)
        log.warning("第 %d/%d 次请求失败(%s)，%d 秒后重试", attempt, retries, last_err, wait)
        time.sleep(wait)
    raise RuntimeError(f"下载失败: {url} | 最后错误: {last_err}")


def locate_header(lines: list[str]) -> int:
    """定位表头行索引：含全部基准列的行。返回 -1 表示未找到。"""
    for idx, line in enumerate(lines):
        cells = [c.strip('"') for c in line.split(",")]
        if all(col in cells for col in BASE_COLUMNS):
            return idx
    return -1


def parse_bundle(content: bytes, start_year: int, end_year: int):
    """解析 ZIP：返回 (表头, 数据行, 国家元数据行, 主数据文件名)。"""
    zf = zipfile.ZipFile(io.BytesIO(content))
    names = zf.namelist()
    api_name = next((n for n in names if n.startswith("API_")), None)
    if api_name is None:
        raise RuntimeError(f"ZIP 内未找到 API_*.csv：{names}")
    meta_name = next((n for n in names if n.startswith("Metadata_Country")), None)

    raw = zf.read(api_name).decode("utf-8-sig")
    lines = raw.splitlines()
    header_idx = locate_header(lines)
    if header_idx < 0:
        raise RuntimeError("未找到表头行（缺 Country Name / Country Code 等列）")

    header_cells = [c.strip('"') for c in lines[header_idx].split(",")]
    keep = [c for c in header_cells if c.isdigit() and start_year <= int(c) <= end_year]
    keep_idx = [header_cells.index(c) for c in keep]
    rows = []
    for line in lines[header_idx + 1:]:
        if not line.strip():
            continue
        cells = next(csv.reader([line]))
        if len(cells) < len(header_cells):
            continue
        # 前 4 列为维度键（国家名/国家代码/指标名/指标代码），其后接目标年份值
        dim = [cells[i].strip('"') for i in range(len(BASE_COLUMNS))]
        vals = [cells[i].strip('"') for i in keep_idx]
        rows.append(dim + vals)

    meta_rows = []
    if meta_name:
        meta_rows = [ln for ln in zf.read(meta_name).decode("utf-8-sig").splitlines() if ln.strip()]
    return header_cells[:4] + keep, rows, meta_rows, api_name


def run(start_year: int, end_year: int, force: bool = False, indicators: dict | None = None) -> Path:
    indicators = indicators or cfg.INDICATORS
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    ARCHIVE.mkdir(parents=True, exist_ok=True)

    all_header: list[str] | None = None
    all_rows: list[list[str]] = []
    meta_rows: list[str] = []
    downloaded, skipped = 0, 0

    for code, label in indicators.items():
        saved = ARCHIVE / f"{code}_bulk.csv"
        if saved.exists() and not force:
            log.info("指标 %s 已存在归档，跳过下载（--force 可强制重下）", code)
            skipped += 1
        else:
            url = CSV_BUNDLE_URL.format(indicator=code)
            log.info("下载官方 CSV 批量包: %s (%s)", code, label)
            resp = request_with_retry(url)
            saved.write_bytes(resp.content)          # 原始 ZIP 归档（对应 HDFS 归档区）
            downloaded += 1
        # 无论本次是否下载，一律以归档文件为准解析，保证宽表始终是全量指标
        header, rows, meta, api_name = parse_bundle(saved.read_bytes(), start_year, end_year)
        if all_header is None:
            all_header = header
        elif header != all_header:
            raise RuntimeError(f"指标 {code} 表头与首个指标不一致，无法合并")
        all_rows.extend(rows)
        if meta and not meta_rows:
            meta_rows = meta
        log.info("  %s -> %s，解析数据行 %d，列 %d", api_name, saved.name, len(rows), len(header))

    if not all_rows:
        raise RuntimeError("未获取到任何数据行，请先执行一次下载")

    out = RAW_DIR / OUT_NAME
    with out.open("w", encoding="utf-8-sig", newline="") as f:
        w = csv.writer(f)
        w.writerow(all_header)
        w.writerows(all_rows)

    if meta_rows:
        (RAW_DIR / "Metadata_Country.csv").write_text("\n".join(meta_rows), encoding="utf-8-sig")

    log.info("合并完成: %s | 指标 %d 个 | 数据行 %d | 年份 %d-%d | 下载 %d 跳过 %d",
             out, len(indicators), len(all_rows), start_year, end_year, downloaded, skipped)
    return out


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--start-year", type=int, default=cfg.START_YEAR)
    ap.add_argument("--end-year", type=int, default=cfg.END_YEAR)
    ap.add_argument("--force", action="store_true", help="强制重新下载（覆盖归档）")
    ap.add_argument("--indicator", default="", help="仅下载单个指标代码")
    args = ap.parse_args()
    ind = {args.indicator: cfg.INDICATORS.get(args.indicator, args.indicator)} if args.indicator else None
    out = run(args.start_year, args.end_year, args.force, ind)
    print(f"[下载完成] {out}")
