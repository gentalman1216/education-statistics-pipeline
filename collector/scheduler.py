"""采集定时调度入口（王晓负责：定时调度、断点续跑、超时重试与接口异常处理）。

提供两种运行方式：
1. --once：立即执行一轮「API 增量采集 + CSV 批量导入」，适合用于 Windows 任务计划程序；
2. --interval-minutes N：进程内 APScheduler 定时调度（可选依赖，未安装时给出 schtasks 替代命令）。

单轮失败只记录日志不中断调度；游标与批次号保证重试安全、不产生重复数据。
"""
import argparse
import logging
import sys
import time
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import config as cfg
from collector import api_collector, csv_importer

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.FileHandler(cfg.DATA_DIR / "scheduler.log", encoding="utf-8"),
              logging.StreamHandler()],
)
log = logging.getLogger("scheduler")


def run_once(start_year: int, end_year: int, dry_run: bool = False) -> None:
    """执行一轮采集：先 API 增量，再 CSV 批量导入；异常隔离在单轮内。"""
    log.info("===== 调度轮次开始 %s =====", datetime.now().isoformat(timespec="seconds"))
    try:
        api_collector.run(start_year, end_year, dry_run=dry_run)
    except Exception as exc:
        log.exception("API 增量采集本轮失败，游标停留在上次确认位点: %s", exc)
    csv_path = cfg.DATA_DIR / "Education Statistics.csv"
    if csv_path.exists():
        try:
            csv_importer.run(csv_path)
        except Exception as exc:
            log.exception("CSV 批量导入本轮失败，批次文件已保留待重跑: %s", exc)
    else:
        log.warning("未发现 %s，跳过离线 CSV 导入", csv_path)
    log.info("===== 调度轮次结束 %s =====", datetime.now().isoformat(timespec="seconds"))


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--start-year", type=int, default=cfg.START_YEAR)
    ap.add_argument("--end-year", type=int, default=cfg.END_YEAR)
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--interval-minutes", type=int, default=0,
                    help=">0 时启用 APScheduler 周期调度；0 表示立即执行一次")
    args = ap.parse_args()

    if args.interval_minutes <= 0:
        run_once(args.start_year, args.end_year, args.dry_run)
        return

    try:
        from apscheduler.schedulers.background import BackgroundScheduler
    except ImportError:
        log.error("未安装 apscheduler，请先 pip install apscheduler；"
                  "或使用 Windows 任务计划程序：schtasks /Create /TN EduCollect "
                  "/TR \"python collector/scheduler.py --once\" /SC DAILY /ST 09:00")
        sys.exit(1)

    scheduler = BackgroundScheduler()
    scheduler.add_job(run_once, "interval", minutes=args.interval_minutes,
                      args=[args.start_year, args.end_year],
                      kwargs={"dry_run": args.dry_run},
                      max_instances=1, coalesce=True, misfire_grace_time=60)
    scheduler.start()
    log.info("定时调度已启动，每 %d 分钟执行一轮", args.interval_minutes)
    try:
        while True:
            time.sleep(60)
    except (KeyboardInterrupt, SystemExit):
        scheduler.shutdown()
        log.info("定时调度已停止")


if __name__ == "__main__":
    main()
