#!/usr/bin/env bash
# 第35题 一键全链路执行脚本（王晓 · 采集组）
#
# 用法：
#   bash scripts/run_all.sh            # 完整跑：采集1 + 采集2 + 存储2 + 存储1 + 对账 + 图表
#   bash scripts/run_all.sh --no-kafka # 跳过需要 Kafka 的步骤（Docker 未起时用）
#
# 每一步都会打印 [STEP n/9] 标记，方便对照截图清单逐张截图。
set -uo pipefail

cd "$(dirname "$0")/.."
ROOT="$(pwd)"
PY="${PYTHON:-python}"
NO_KAFKA=0
[[ "${1:-}" == "--no-kafka" ]] && NO_KAFKA=1
# 采集年份区间：默认取最近两年（外网稳定、演示快）。
# 需要全量 2010-2024 时用环境变量覆盖：START_YEAR=2010 END_YEAR=2024 bash scripts/run_all.sh
API_START="${START_YEAR:-2023}"
API_END="${END_YEAR:-2024}"

step() { echo ""; echo "=============================================================="; echo "[STEP $1/9] $2"; echo "=============================================================="; }
has_docker() { docker info >/dev/null 2>&1; }
FAILED=""
note_fail() { FAILED="${FAILED} STEP$1"; echo ""; echo ">>> [FAIL] STEP $1 执行失败，其余步骤继续执行"; }

step 1 "环境自检"
$PY -c "import requests,pandas,numpy,matplotlib,duckdb;print('Python 依赖 OK')" || { echo "缺少依赖，请先 pip install -r requirements.txt"; exit 1; }
if has_docker; then
  echo "Docker 守护进程：运行中"
else
  echo "Docker 守护进程：未运行"
fi

step 2 "拉起容器（Kafka + ClickHouse）"
if has_docker; then
  docker compose up -d
  echo "等待 Kafka / ClickHouse 就绪..."
  for i in $(seq 1 60); do
    CH=$(curl -s -o /dev/null -w "%{http_code}" "http://localhost:8123/ping" 2>/dev/null || echo 000)
    [[ "$CH" == "200" ]] && { echo "ClickHouse 就绪（第 ${i}0 秒）"; break; }
    sleep 2
  done
  docker compose ps
else
  echo "跳过：未检测到 Docker"
fi

step 3 "采集方式1：世界银行 API 增量采集（dry-run 验证）"
$PY collector/api_collector.py --dry-run --start-year "$API_START" --end-year "$API_END" || note_fail 3

step 4 "采集方式1：正式采集并写入 Kafka"
if [[ $NO_KAFKA -eq 0 ]] && has_docker; then
  $PY collector/api_collector.py --start-year "$API_START" --end-year "$API_END" || note_fail 4
else
  $PY collector/api_collector.py --dry-run --start-year "$API_START" --end-year "$API_END" || note_fail 4
fi

step 5 "采集方式2：官方 CSV 批量导入（校验 + 宽转长 + 对账）"
$PY collector/wb_csv_downloader.py --start-year 2010 --end-year 2024 || note_fail 5
$PY collector/csv_importer.py "data/kaggle_raw/Education Statistics.csv" \
  $([[ $NO_KAFKA -eq 0 ]] && has_docker && echo "--to-kafka" || echo "") || note_fail 5

step 6 "存储方式2：ClickHouse 写入与幂等校验"
if has_docker; then
  if [[ $NO_KAFKA -eq 0 ]]; then
    $PY streaming/kafka_to_clickhouse.py || note_fail 6
  else
    $PY streaming/kafka_to_clickhouse.py --from-csv data/education_stat_ods.csv || note_fail 6
  fi
  docker exec edu-clickhouse clickhouse-client --query \
    "SELECT count() AS rows, uniqExact(event_id) AS uniq FROM education.education_stat_dwd" || note_fail 6
  docker exec edu-clickhouse clickhouse-client --query \
    "SELECT country_code, indicator_code, year, round(value_sum / record_count, 2) AS avg_value FROM education.education_stat_country_year_mv WHERE year=2024 AND indicator_code='SE.PRM.ENRR' ORDER BY avg_value DESC LIMIT 10" || note_fail 6
else
  echo "未检测到 Docker，改用嵌入式 chdb 引擎执行同一套 ClickHouse 存储链路"
  $PY storage/init_clickhouse.py || note_fail 6
  $PY streaming/kafka_to_clickhouse.py --from-csv data/education_stat_ods.csv --truncate || note_fail 6
  $PY storage/verify_clickhouse.py || note_fail 6
fi

step 7 "存储方式1：数仓分层（ODS/DWD/DWS）"
$PY scripts/hive_local_fallback.py || note_fail 7
echo "Hive 建表语句见 storage/hive_ods_dwd_dws.sql"

step 8 "质量对账（8 条规则 + 四方条数核对）"
$PY scripts/reconcile.py || note_fail 8

step 9 "分析与可视化（四张图）"
$PY analysis/plot_report.py || note_fail 9

echo ""
echo "=============================================================="
echo "全链路执行完毕。截图清单（15 张）："
echo "  A-1 Docker Desktop Engine running"
echo "  A-2 docker compose 拉取镜像过程"
echo "  A-3 docker compose ps 两个服务 Up"
echo "  A-4 浏览器打开 http://localhost:8123"
echo "  B-1 collector/wb_csv_downloader.py 下载日志"
echo "  C-1 collector/api_collector.py 采集日志"
echo "  C-2 data/api_checkpoint.json 断点游标"
echo "  C-3 二次运行增量 0 / 耗时 0.0s"
echo "  C-4 collector/scheduler.py 周期调度日志"
echo "  D-1 collector/csv_importer.py 导入日志（对账=True）"
echo "  D-2 data/batch_report_CSV_*.json 批次报告"
echo "  E-1 streaming/kafka_to_clickhouse.py 写入日志"
echo "  E-2 ClickHouse 查询结果"
echo "  F-1 scripts/hive_local_fallback.py 三层行数"
echo "  G-1 data/reconciliation_report.json 对账报告"
echo "  G-2~G-5 output/01_trend.png ~ 04_cluster.png"
if [[ -n "$FAILED" ]]; then
  echo "=============================================================="
  echo "存在失败步骤:$FAILED"
  echo "=============================================================="
else
  echo "=============================================================="
  echo "全部 9 个步骤执行成功"
  echo "=============================================================="
fi
