"""采集方式2 收尾：ODS 分区落地（按 year 拆分）单元测试。"""
import pandas as pd

from collector import ods_partition as op


def _write_ods(path, rows):
    df = pd.DataFrame(rows, columns=["event_id", "country_code", "indicator_code",
                                     "year", "value", "batch_id"])
    df.to_csv(path, index=False, encoding="utf-8-sig")
    return df


def test_partition_split_by_year_and_manifest(tmp_path):
    src = tmp_path / "ods.csv"
    _write_ods(src, [
        ["CHN_SE.PRM.ENRR_2023", "CHN", "SE.PRM.ENRR", 2023, 99.0, "B1"],
        ["BRA_SE.PRM.ENRR_2023", "BRA", "SE.PRM.ENRR", 2023, 95.0, "B1"],
        ["CHN_SE.PRM.ENRR_2024", "CHN", "SE.PRM.ENRR", 2024, 100.0, "B1"],
    ])
    root = tmp_path / "ods_partitioned"
    manifest = op.partition_ods(src, root)

    assert manifest["total_rows"] == 3
    assert manifest["partition_count"] == 2
    assert [p["partition"] for p in manifest["partitions"]] == ["year=2023", "year=2024"]
    assert manifest["partitions"][0]["rows"] == 2
    assert (root / "year=2023" / "part-00000.csv").exists()
    assert (root / "_SUCCESS").exists()
    assert (tmp_path / op.MANIFEST_NAME).exists()

    ok, total = op.verify_partitions(manifest, root)
    assert ok is True and total == 3
    # 分区文件自带表头且年份单一只含该年数据
    part = pd.read_csv(root / "year=2024" / "part-00000.csv")
    assert list(part["year"].unique()) == [2024]
    assert list(part.columns)[:2] == ["event_id", "country_code"]


def test_repartition_removes_stale_year_dirs(tmp_path):
    src = tmp_path / "ods.csv"
    _write_ods(src, [
        ["CHN_SE.PRM.ENRR_2023", "CHN", "SE.PRM.ENRR", 2023, 99.0, "B1"],
        ["CHN_SE.PRM.ENRR_2024", "CHN", "SE.PRM.ENRR", 2024, 100.0, "B1"],
    ])
    root = tmp_path / "ods_partitioned"
    op.partition_ods(src, root)
    assert (root / "year=2023").exists()

    # 第二次只用 2024 年数据重跑：旧的 year=2023 目录必须被清掉，避免残留脏分区
    _write_ods(src, [["CHN_SE.PRM.ENRR_2024", "CHN", "SE.PRM.ENRR", 2024, 100.0, "B2"]])
    manifest = op.partition_ods(src, root)
    assert not (root / "year=2023").exists()
    assert manifest["partition_count"] == 1
    ok, total = op.verify_partitions(manifest, root)
    assert ok is True and total == 1


def test_missing_required_column_raises(tmp_path):
    src = tmp_path / "ods.csv"
    pd.DataFrame([["A", "CHN", 2024]], columns=["event_id", "country_code", "period"]) \
        .to_csv(src, index=False, encoding="utf-8-sig")
    try:
        op.partition_ods(src, tmp_path / "out")
    except ValueError as exc:
        assert "year" in str(exc) or "event_id" in str(exc)
    else:  # pragma: no cover - 未按预期抛错
        raise AssertionError("缺少列时应抛出 ValueError")
