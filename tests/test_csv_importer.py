"""采集方式2（Kaggle/官方 CSV 批量导入）单元测试：文件校验、表头定位、
Schema 契约、宽转长、脏数据隔离与批次对账恒等式。"""
import json

import pandas as pd
import pytest

import config as cfg
from collector import csv_importer as cim


def make_wide(rows: list[dict] | None = None) -> pd.DataFrame:
    if rows is None:
        rows = [
            {"Country Name": "China", "Country Code": "CHN",
             "Indicator Name": "Primary enrollment", "Indicator Code": "SE.PRM.ENRR",
             "2018": 100.0, "2019": None},
            {"Country Name": "Brazil", "Country Code": "BRA",
             "Indicator Name": "Primary enrollment", "Indicator Code": "SE.PRM.ENRR",
             "2018": 130.0, "2019": "n/a"},
        ]
    return pd.DataFrame(rows)


# ---------- 文件级校验 ----------

def test_validate_csv_ok_and_md5_mismatch(tmp_path):
    p = tmp_path / "sample.csv"
    p.write_text("a,b\n1,2\n", encoding="utf-8")
    meta = cim.validate_csv(p)
    assert meta["size"] > 0 and len(meta["md5"]) == 32 and meta["lines"] == 2
    assert meta["encoding"] in {"utf-8-sig", "utf-8"}

    with pytest.raises(ValueError, match="MD5 校验失败"):
        cim.validate_csv(p, expect_md5="0" * 32)


def test_validate_csv_rejects_empty_file(tmp_path):
    p = tmp_path / "empty.csv"
    p.write_bytes(b"")
    with pytest.raises(ValueError, match="为空"):
        cim.validate_csv(p)


# ---------- 表头定位（官方批量包带前置说明行） ----------

def test_read_wide_table_handles_preamble_rows(tmp_path):
    txt = (
        "Data Source: World Bank\n"
        "Last Updated Date: 2026-01-01\n"
        "Some meta line\n"
        "Another line\n"
        "Country Name,Country Code,Indicator Name,Indicator Code,2018,2019\n"
        "China,CHN,Primary enrollment,SE.PRM.ENRR,100,101\n"
    )
    p = tmp_path / "official.csv"
    p.write_text(txt, encoding="utf-8-sig")

    df, skipped = cim.read_wide_table(p, "utf-8-sig")
    assert skipped == 4  # 4 行前置说明必须被跳过，返回真实跳过行数
    assert list(df.columns[:4]) == cim.REQUIRED_COLUMNS
    assert len(df) == 1 and df.iloc[0]["Country Code"] == "CHN"


def test_read_wide_table_plain_header_returns_zero(tmp_path):
    p = tmp_path / "plain.csv"
    p.write_text(
        "Country Name,Country Code,Indicator Name,Indicator Code,2018\n"
        "China,CHN,Primary enrollment,SE.PRM.ENRR,100\n",
        encoding="utf-8",
    )
    df, skipped = cim.read_wide_table(p, "utf-8")
    assert skipped == 0 and len(df) == 1


def test_read_wide_table_raises_when_header_missing(tmp_path):
    p = tmp_path / "noheader.csv"
    p.write_text("foo,bar,baz\n1,2,3\n", encoding="utf-8")
    with pytest.raises(ValueError, match="未找到表头行"):
        cim.read_wide_table(p, "utf-8")


# ---------- Schema 契约 ----------

def test_validate_schema_passes_clean_table():
    assert cim.validate_schema(make_wide()) == []


def test_validate_schema_flags_year_gap_and_bad_country_code():
    df = make_wide([
        {"Country Name": "China", "Country Code": "CH", "Indicator Name": "P", "Indicator Code": "X",
         "2018": 1.0, "2020": 2.0},
    ])
    issues = cim.validate_schema(df)
    assert any("年份列不连续" in i for i in issues)
    assert any("国家代码格式异常" in i for i in issues)


def test_validate_schema_requires_columns_and_year_columns():
    with pytest.raises(ValueError, match="缺少必要字段"):
        cim.validate_schema(pd.DataFrame({"Country Code": ["CHN"]}))
    with pytest.raises(ValueError, match="未找到合法年份列"):
        cim.validate_schema(pd.DataFrame([{
            "Country Name": "China", "Country Code": "CHN",
            "Indicator Name": "P", "Indicator Code": "X", "1950": 1.0,
        }]))


# ---------- 宽转长、脏数据隔离与对账 ----------

def test_wide_to_long_maps_columns_and_isolates_bad_rows(tmp_path, monkeypatch):
    monkeypatch.setattr(cfg, "BAD_DIR", tmp_path)
    df = make_wide()

    long_df, bad, dup = cim.wide_to_long_with_stats(df, "TEST_BATCH")

    assert list(long_df.columns) == [
        "event_id", "country_code", "country_name", "indicator_code",
        "indicator_name", "year", "value", "batch_id", "source", "collect_time",
    ]
    assert len(long_df) == 2 and bad == 2 and dup == 0
    assert set(long_df["event_id"]) == {"CHN_SE.PRM.ENRR_2018", "BRA_SE.PRM.ENRR_2018"}
    assert set(long_df["country_code"]) == {"CHN", "BRA"}
    assert (long_df["batch_id"] == "TEST_BATCH").all()
    assert (tmp_path / "TEST_BATCH_bad.csv").exists()  # 脏数据必须落盘隔离

    check = cim.reconcile(df, long_df, bad, dup)
    assert check["balanced"] is True
    assert check["expected_rows"] == len(df) * 2 == 4
    assert check["valid_rows"] + check["bad_rows"] + check["duplicate_rows"] == check["actual_rows"]
    assert check["event_id_unique"] is True


def test_duplicate_event_id_is_quarantined(tmp_path, monkeypatch):
    monkeypatch.setattr(cfg, "BAD_DIR", tmp_path)
    base = make_wide([
        {"Country Name": "China", "Country Code": "CHN", "Indicator Name": "P",
         "Indicator Code": "X", "2018": 10.0},
    ])
    df = pd.concat([base, base], ignore_index=True)

    long_df, bad, dup = cim.wide_to_long_with_stats(df, "DUP_BATCH")

    assert bad == 0 and dup == 1
    assert len(long_df) == 1 and long_df["event_id"].is_unique
    assert (tmp_path / "DUP_BATCH_dup.csv").exists()


def test_run_end_to_end_produces_ods_and_balanced_batch_report(tmp_path, monkeypatch):
    data_dir, archive_dir, bad_dir = tmp_path / "data", tmp_path / "archive", tmp_path / "bad"
    for d in (data_dir, archive_dir, bad_dir):
        d.mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr(cfg, "DATA_DIR", data_dir)
    monkeypatch.setattr(cfg, "ARCHIVE_DIR", archive_dir)
    monkeypatch.setattr(cfg, "BAD_DIR", bad_dir)

    src = tmp_path / "Education Statistics.csv"
    src.write_text(
        "Country Name,Country Code,Indicator Name,Indicator Code,2018,2019\n"
        "China,CHN,Primary enrollment,SE.PRM.ENRR,100,101\n"
        "Brazil,BRA,Primary enrollment,SE.PRM.ENRR,130,\n",
        encoding="utf-8",
    )

    cim.run(src, out_name="education_stat_ods.csv")

    ods = pd.read_csv(data_dir / "education_stat_ods.csv")
    assert len(ods) == 3 and ods["event_id"].is_unique

    reports = list(data_dir.glob("batch_report_CSV_*.json"))
    assert len(reports) == 1
    report = json.loads(reports[0].read_text(encoding="utf-8"))
    assert report["source_rows"] == 2 and report["target_rows"] == 3
    assert report["bad_rows"] == 1
    assert report["reconciliation"]["balanced"] is True
    assert report["check"] == "PASS"
