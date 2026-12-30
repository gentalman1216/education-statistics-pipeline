"""存储方式1 的本地兜底：用 DuckDB 完整演示 ODS / DWD / DWS 分层建模。
当 Windows Docker 启动 Hadoop/Hive 遇阻时使用，分层逻辑与 storage/hive_ods_dwd_dws.sql 一致。
"""
import sys
from pathlib import Path

import duckdb

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import config as cfg

ods_csv = cfg.DATA_DIR / "education_stat_ods.csv"
if not ods_csv.exists():
    raise FileNotFoundError("请先运行 collector/csv_importer.py 生成 education_stat_ods.csv")

db = cfg.DATA_DIR / "education_warehouse.duckdb"
con = duckdb.connect(str(db))

# ODS 原始层
# 说明：pandas 写出的 CSV 中 indicator_name 含逗号且引号被转义为 ""，
# DuckDB 的自动方言嗅探在这种情况下会失败，故显式指定分隔符/引号/转义并关闭严格模式。
con.execute("""
CREATE OR REPLACE TABLE education_stat_ods AS
SELECT * FROM read_csv(
    ?, delim=',', header=true, quote='"', escape='"',
    strict_mode=false, null_padding=true, ignore_errors=false
)
""", [str(ods_csv)])

# DWD 明细层：去重、空值处理、异常值过滤、编码统一
con.execute("""
CREATE OR REPLACE TABLE education_stat_dwd AS
SELECT DISTINCT
    upper(trim(country_code)) AS country_code,
    trim(country_name) AS country_name,
    upper(trim(indicator_code)) AS indicator_code,
    trim(indicator_name) AS indicator_name,
    CAST(year AS INTEGER) AS year,
    CAST(value AS DOUBLE) AS value,
    batch_id, source, collect_time
FROM education_stat_ods
WHERE country_code IS NOT NULL AND trim(country_code) <> ''
  AND indicator_code IS NOT NULL AND trim(indicator_code) <> ''
  AND year BETWEEN 1960 AND 2100
  AND value IS NOT NULL
""")

# DWS 汇总层：国家-指标-年度主题聚合
con.execute("""
CREATE OR REPLACE TABLE education_stat_dws_country_year AS
SELECT country_code, max(country_name) AS country_name,
       indicator_code, max(indicator_name) AS indicator_name,
       year, round(avg(value), 4) AS avg_value, count(1) AS record_count
FROM education_stat_dwd
GROUP BY country_code, indicator_code, year
""")

for tbl in ("education_stat_ods", "education_stat_dwd", "education_stat_dws_country_year"):
    print(tbl, con.execute(f"SELECT count(*) FROM {tbl}").fetchone()[0])
print("质量校验-重复event_id:",
      con.execute("SELECT count(*) - count(DISTINCT country_code || indicator_code || CAST(year AS VARCHAR)) FROM education_stat_dwd").fetchone()[0])
print(f"本地数仓文件: {db}")
con.close()
