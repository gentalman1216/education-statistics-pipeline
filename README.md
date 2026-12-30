# 第35题：教育统计指标采集存储与教育发展分析系统

[![ci](https://github.com/gentalman1216/education-statistics-pipeline/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/gentalman1216/education-statistics-pipeline/actions/workflows/ci.yml)

《数据采集与数据存储综合设计》课程设计 —— 数据与数据工程专业适配版（单机可运行）。

## 一、四大模块与实现方法

| 模块 | 题目方法 | 本项目的实现 |
|---|---|---|
| 采集方式1 | 开放API定时增量采集 | 世界银行开放 API（`api.worldbank.org/v2`，免费无 Key），按年份时间窗 + 分页游标增量；429 `Retry-After` 退避、指数退避重试、分页条数校验、断点游标持久化、原始 JSON 按「数据源/接口/日期/批次」归档、脏数据隔离、采集审计日志、写 Kafka `education-indicator-events` |
| 采集方式2 | 离线批量同步与公开数据集导入 | 世界银行官方 CSV 批量包（`downloadformat=csv`，免登录、与 Kaggle 数据集同构）+ `collector/wb_csv_downloader.py` 自动下载归档；下载后校验大小/行数/编码/MD5；宽表转长表（国家×指标×年份）；字段映射、类型转换、脏数据隔离；记录批次号、源行数、目标行数与校验结果；输出 ODS 文件 |
| 存储方式1 | HDFS 数据湖 + Hive 数仓 | ODS 外部表（Parquet/TextFile）→ DWD 明细层去重清洗 → DWS 汇总层；分区修复、行数波动与空值率质量校验（附 DuckDB 本地分层兜底脚本） |
| 存储方式2 | ClickHouse 列式 OLAP | `education_stat_dwd` 宽表，`ReplacingMergeTree` 幂等去重、按年份分区、`ORDER BY (country_code, indicator_code, year)`；物化视图预计算国家年度指标；Kafka 消费写入与 CSV 离线导入双通道 |

## 二、软件环境

- **Docker Desktop**（Windows，开启 WSL2 后端；内存建议 ≥ 6 GB）
- **Anaconda Navigator**（Python 3.10+），创建独立环境：
  ```bash
  conda create -n course35 python=3.10 -y
  conda activate course35
  pip install -r requirements.txt
  ```
- 容器服务：Kafka 3.7.1（KRaft 单节点）、ClickHouse 24.8；可选 Hadoop 3.3.6 + Hive 3.1.3 + PostgreSQL 15（Metastore）
- 数据集：`https://www.kaggle.com/datasets/theworldbank/education-statistics`，下载后把 CSV 放到 `data/Education Statistics.csv`

## 三、分步运行

```bash
# 1. 启动 Kafka + ClickHouse（在项目根目录执行）
docker compose up -d

# 2. 采集方式1：世界银行 API 增量采集（可先 --dry-run 验证）
python collector/api_collector.py --dry-run --start-year 2020 --end-year 2024
python collector/api_collector.py --start-year 2010 --end-year 2024

# 3. 采集方式2：离线 CSV 导入（生成 data/education_stat_ods.csv 与批次报告）
# 2.1 先准备真实数据源：世界银行官方 CSV 批量包（免登录，与 Kaggle 数据集同构）
python collector/wb_csv_downloader.py --start-year 2010 --end-year 2024
# 2.2 再做校验 + 宽转长 + 批次对账
python collector/csv_importer.py "data/kaggle_raw/Education Statistics.csv"
# 如需同时写入 Kafka：python collector/csv_importer.py "data/kaggle_raw/Education Statistics.csv" --to-kafka
# 2.3 可选：世界银行 EdStats 官方离线数据包（2019 版，观测止于 2016，作为补充源不覆盖主 ODS）
python collector/edstats_adapter.py --src-dir "D:/迅雷下载/35/edstats-csv-zip-32-mb-"

# 4. 存储方式2：写入 ClickHouse（二选一）
python streaming/kafka_to_clickhouse.py --from-csv data/education_stat_ods.csv   # 最快验收
python streaming/kafka_to_clickhouse.py                                          # 从 Kafka 消费

# 5. 存储方式1：Hive 数仓（可选，需更多内存）
docker compose --profile hadoop up -d
# Hive 建表与分层 ETL：把 storage/hive_ods_dwd_dws.sql 中的 ${bizdate} 替换为当天日期后在 HiveServer2 执行
# 若 Hadoop 部署受阻，改用本地三层数仓演示：
python scripts/hive_local_fallback.py

# 6. 分析与可视化（静态 PNG + pyecharts/ECharts 交互式 HTML）
python analysis/plot_report.py
python analysis/plot_pyecharts.py
```

## 四、验收要点

- `data/api_checkpoint.json`：API 断点游标；`data/collect_audit.log`：请求审计日志
- `data/archive/`：原始 JSON/CSV 归档；`data/bad/`：脏数据隔离；`data/batch_report_*.json`：批次对账
- `data/education_warehouse.duckdb`（或 Hive 表）：ODS / DWD / DWS 三层
- ClickHouse `education.education_stat_dwd` 与 `education_stat_country_year_mv`
- `output/01_trend.png`~`04_cluster.png` 与 `output/pyecharts_all.html`：趋势折线、指标相关性热力图、国家排行柱状、聚类分布图（HTML 配套本地 `echarts.min.js`，可离线打开）

## 四之二、存储方式2 的两种后端（Docker 不可用时的等价方案）

`streaming/kafka_to_clickhouse.py` 与 `storage/init_clickhouse.py` 统一按
「**HTTP 服务优先、嵌入式 chdb 兜底**」选择后端，业务逻辑与 SQL 完全一致：

| 后端 | 触发条件 | 说明 |
|---|---|---|
| ClickHouse 服务（HTTP 8123） | `docker compose up -d` 后容器已就绪 | 生产形态，支持 Kafka 引擎表与 `Kafka -> DWD` 物化视图 |
| 嵌入式 chdb 引擎 | 服务不可达时自动回退 | ClickHouse 官方维护的嵌入式引擎，SQL 方言、表引擎、物化视图、分区、TTL 行为一致；无 Kafka 引擎 |

```bash
# 建库建表（DDL 与 storage/clickhouse_init.sql 一致）
python storage/init_clickhouse.py
# ODS CSV -> ClickHouse（--truncate 保证离线批次可重复运行）
python streaming/kafka_to_clickhouse.py --from-csv data/education_stat_ods.csv --truncate
# 五项实机验证：明细总览 / 幂等去重 / 物化视图 / 分区 / 聚合查询
python storage/verify_clickhouse.py
```

> 2026-12-30 实测结论：本机 Docker Desktop 因 `wsl.exe` 被安全策略列入程序黑名单、WSL2 后端无法启动，
> 已用官方 chdb 引擎完成等价验证——16204 行写入、重复写入 200 行后 `OPTIMIZE FINAL` 合并回 16204 行，
> 物化视图正确聚合，15 个年份分区正常。详见 `实操手册-王晓-采集组.md` §0.1。

## 五、说明

- 世界银行 API 当前免费、无需 Key；代码已预留 `Authorization` 扩展位与 429 限流退避，答辩可说明生产环境如何接入鉴权与配额管理。
- 可视化中的区域对比采用合规图表方式呈现；若课程要求补「世界地图」，须使用合规底图服务与经审核的地理数据，不在本项目中内置境外地图服务。
- 课程设计重点为「两种采集方法 + 两种存储方法」，第 5、6 项分析与可视化已提供可直接运行的完整实现，可按报告篇幅取舍。
- `scripts/run_all.sh` 默认采集最近两年（外网稳定、演示快）；需全量 2010–2024 时用
  `START_YEAR=2010 END_YEAR=2024 bash scripts/run_all.sh` 覆盖。

## 六、工程化验证（pytest / ruff / CI）

借鉴 DataTalksClub Zoomcamp 第 6 模块「PR 在 CI 中跑测试」的工程范式，补齐单元测试与静态检查：

```bash
python -m pip install -r requirements-dev.txt   # 或 CI 最小依赖：requirements-ci.txt
python -m ruff check .                          # 静态检查（仅暴露真实错误的规则集）
python -m pytest -q                             # 36 个测试，约 8 秒
python -m pytest -m integration -q              # 仅 chdb 集成测试（需本机 chdb）
python -m pytest --cov --cov-report=term-missing
```

| 测试文件 | 覆盖点 | 用例数 |
|---|---|---|
| `tests/test_api_collector.py` | `Retry-After` 解析、429/超时退避、404 不重试、重试耗尽、游标原子写与回读、`normalize()` 字段映射与脏数据判空 | 8 |
| `tests/test_csv_importer.py` | 空文件/MD5 校验、前置说明行表头定位、Schema 契约（年份缺口、国家代码）、宽转长、脏数据/重复主键隔离、对账恒等式、`run()` 端到端 | 11 |
| `tests/test_reconcile.py` | 8 条质量规则：干净数据全 PASS，每条规则被定向污染后独立 FAIL（重复主键、空值、越界年份、识字率 >100、毛入学率 >100 合法） | 6 |
| `tests/test_clickhouse_pipeline.py` | `to_datetime()` / `to_row()` 类型映射、无效记录过滤；`chdb` 集成：建表→写入→物化视图聚合→重复写入 `OPTIMIZE FINAL` 回到基线→按 year 分区 | 10 |
| `tests/test_plot_report.py` | 合成 ODS 冒烟：四张 PNG 与摘要文件均生成 | 1 |

- CI：`.github/workflows/ci.yml`，Python 3.11 / 3.12 / 3.13 矩阵，依次执行 `ruff check` 与 `pytest --cov`。
- **测试驱动的真实修复（3 个缺陷）**：
  1. `collector/csv_importer.py::read_wide_table`：官方批量包前置说明行会使首次 `read_csv` 直接抛 `ParserError`，表头探测兜底从未执行——已捕获并改为逐行定位，且 `skipped_meta_rows` 返回真实跳过行数（原多算 1）。
  2. `collector/api_collector.py::request_with_backoff`：`Retry-After: 0` 被 `or` 判为假值而回落随机退避——改为 `is not None` 判断。
  3. `analysis/analyze.py`：使用 `argparse` 却未导入（`--help` 直接 `NameError`）——已补导入。
  另修正 `storage/verify_clickhouse.py` 一处 UTF-8 替换符乱码、`edstats_adapter.py` / `wb_csv_downloader.py` 未用变量与多余导入，ruff 全量通过（0 error）。
