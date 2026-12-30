"""采集方式2 收尾：把 ODS 长表按 year 落地为 Hive 风格分区目录（HDFS ODS 分区落地）。

离线 CSV 导入得到的 ODS 长表是一张单文件表；本脚本把它重写为
`ods_partitioned/year=YYYY/part-00000.csv` 的目录结构，与 Hive 外部表
`PARTITIONED BY (year)` 的目录布局一一对应，随后可整目录上传 HDFS：

    hdfs dfs -mkdir -p /warehouse/education/ods
    hdfs dfs -put -f data/ods_partitioned/* /warehouse/education/ods/

在没有 Hadoop 的本机环境里，分区目录本身就是可交付的落地结果：
每个分区文件的行数之和必须等于 ODS 总行数（分区不丢行、不重复）。
"""
import argparse
import json
import shutil
import sys
from datetime import datetime
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import config as cfg

MANIFEST_NAME = "ods_partition_manifest.json"
SUCCESS_NAME = "_SUCCESS"


def partition_ods(ods_csv: Path, root: Path) -> dict:
    """按 year 拆分 ODS 长表并写入分区目录，返回清单（供对账与测试断言）。

    幂等：每次运行先清空 root 下的旧分区目录，避免残留上一次的年份目录。
    """
    ods_csv = Path(ods_csv)
    root = Path(root)
    df = pd.read_csv(
        ods_csv,
        encoding="utf-8-sig",
        dtype={"event_id": str, "country_code": str, "indicator_code": str},
    )
    if "year" not in df.columns or "event_id" not in df.columns:
        raise ValueError("ODS 文件缺少 year / event_id 列，请确认是 csv_importer.py 的输出")

    # 清掉旧分区（只删 root 下的 year=* 目录与 _SUCCESS，不动 root 之外的文件）
    if root.exists():
        for sub in root.iterdir():
            if sub.is_dir() and sub.name.startswith("year="):
                shutil.rmtree(sub)
            elif sub.name in (SUCCESS_NAME, MANIFEST_NAME):
                sub.unlink(missing_ok=True)
    root.mkdir(parents=True, exist_ok=True)

    partitions = []
    for year, part in df.groupby(df["year"].astype(int), sort=True):
        pdir = root / f"year={year}"
        pdir.mkdir(parents=True, exist_ok=True)
        out = pdir / "part-00000.csv"
        part.to_csv(out, index=False, encoding="utf-8", lineterminator="\n")
        partitions.append({"partition": f"year={year}", "rows": int(len(part)),
                           "file": str(out.relative_to(root)).replace("\\", "/")})

    (root / SUCCESS_NAME).write_text("", encoding="utf-8")
    manifest = {
        "source": str(ods_csv),
        "written_at": datetime.now().isoformat(timespec="seconds"),
        "total_rows": int(len(df)),
        "partition_count": len(partitions),
        "partitions": partitions,
    }
    (root.parent / MANIFEST_NAME).write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
    return manifest


def verify_partitions(manifest: dict, root: Path) -> tuple[bool, int]:
    """重读分区文件，校验 行数之和 == ODS 总行数（分区落地对账）。"""
    root = Path(root)
    total = 0
    for item in manifest["partitions"]:
        f = root / item["file"]
        got = len(pd.read_csv(f, encoding="utf-8"))
        total += got
    return total == manifest["total_rows"], total


def main():
    ap = argparse.ArgumentParser(description="ODS 长表 -> year 分区目录（HDFS ODS 分区落地）")
    ap.add_argument("--ods", default=str(cfg.DATA_DIR / "education_stat_ods.csv"))
    ap.add_argument("--root", default=str(cfg.DATA_DIR / "ods_partitioned"))
    args = ap.parse_args()

    manifest = partition_ods(Path(args.ods), Path(args.root))
    ok, total = verify_partitions(manifest, Path(args.root))
    for item in manifest["partitions"]:
        print(f"  {item['partition']:<12} {item['rows']:>6} 行  {item['file']}")
    print(f"分区数={manifest['partition_count']} | 分区行数合计={total} | "
          f"ODS 总行数={manifest['total_rows']} | 对账={'一致' if ok else '不一致'}")
    print(f"落地目录: {args.root}")
    print(f"清单文件: {Path(args.root).parent / MANIFEST_NAME}")
    root_path = Path(args.root).resolve()
    try:
        shown = root_path.relative_to(cfg.BASE_DIR).as_posix()
    except ValueError:
        shown = str(root_path)
    print("上传 HDFS（Hadoop 可用时，在项目根目录执行）：")
    print("  hdfs dfs -mkdir -p /warehouse/education/ods")
    print(f"  hdfs dfs -put -f {shown}/* /warehouse/education/ods/")
    if not ok:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
