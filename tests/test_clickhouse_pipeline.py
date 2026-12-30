"""存储方式2（ClickHouse）单元测试与 chdb 集成测试。

- 单元测试：ODS 记录 -> ClickHouse 行的类型映射、批次过滤；
- 集成测试（-m integration）：在临时目录起嵌入式 chdb 引擎，实跑建表、
  写入、ReplacingMergeTree 幂等去重与物化视图聚合。
"""
from datetime import datetime

import pytest

from streaming import kafka_to_clickhouse as k2c


# ---------- 单元测试 ----------

@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("2026-01-01T00:00:00", datetime(2026, 1, 1, 0, 0, 0)),
        ("2026-01-01 00:00:00", datetime(2026, 1, 1, 0, 0, 0)),
        ("2026-01-01", datetime(2026, 1, 1, 0, 0, 0)),
        (datetime(2026, 1, 1), datetime(2026, 1, 1)),
        ("", None),
        (None, None),
        ("not-a-date", None),
    ],
)
def test_to_datetime_parses_supported_formats(raw, expected):
    assert k2c.to_datetime(raw) == expected


def test_to_row_maps_types_and_null_values():
    rec = {
        "event_id": "CHN_SE.PRM.ENRR_2024",
        "country_code": "CHN", "country_name": "China",
        "indicator_code": "SE.PRM.ENRR", "indicator_name": "小学入学率",
        "year": "2024", "value": "95.5", "unit": "percent",
        "batch_id": "B1", "source": "kaggle_csv",
        "collect_time": "2026-01-01T00:00:00",
    }
    row = k2c.to_row(rec)
    assert len(row) == len(k2c.COLUMNS)
    assert row[5] == 2024  # year 转 int
    assert row[6] == 95.5  # value 转 float
    assert row[10] == datetime(2026, 1, 1)

    null_value = k2c.to_row({**rec, "value": ""})
    assert null_value[6] is None  # Nullable(Float64) 列允许 None


def test_insert_batch_skips_invalid_records_and_uses_declared_columns():
    captured = {}

    class FakeClient:
        def insert(self, table, rows, column_names=None):
            captured.update(table=table, rows=rows, column_names=column_names)

    good = {"event_id": "e1", "country_code": "CHN", "year": 2024, "value": 1.0}
    bad = [
        {"event_id": "", "country_code": "CHN"},
        {"event_id": "e2", "country_code": ""},
        {"event_id": "e3"},  # 无 country_code
    ]
    inserted = k2c.insert_batch(FakeClient(), [good, *bad])
    assert inserted == 1
    assert captured["table"] == k2c.TABLE == "education.education_stat_dwd"
    assert captured["column_names"] == k2c.COLUMNS
    assert len(captured["rows"]) == 1


# ---------- 集成测试（需要本机 chdb 引擎，CI 与本地均可运行） ----------

@pytest.mark.integration
def test_chdb_create_insert_dedup_and_materialized_view(tmp_path):
    pytest.importorskip("chdb")
    import clickhouse_connect

    from storage import init_clickhouse as ich

    client = clickhouse_connect.get_client(interface="chdb", path=str(tmp_path / "chdb"))
    for ddl in (ich.DDL_MAIN, ich.DDL_DWD, ich.DDL_MV):
        client.command(ddl)

    records = [
        {"event_id": "CHN_SE.PRM.ENRR_2024", "country_code": "CHN", "country_name": "China",
         "indicator_code": "SE.PRM.ENRR", "indicator_name": "Enrollment", "year": 2024,
         "value": 100.0, "unit": "percent", "batch_id": "B1", "source": "test",
         "collect_time": "2026-01-01T00:00:00"},
        {"event_id": "BRA_SE.PRM.ENRR_2024", "country_code": "BRA", "country_name": "Brazil",
         "indicator_code": "SE.PRM.ENRR", "indicator_name": "Enrollment", "year": 2024,
         "value": 95.5, "unit": "percent", "batch_id": "B1", "source": "test",
         "collect_time": "2026-01-01T00:00:00"},
    ]

    assert k2c.insert_batch(client, records) == 2
    rows, uniq = client.query(
        "SELECT count(), uniqExact(event_id) FROM education.education_stat_dwd"
    ).result_rows[0]
    assert (rows, uniq) == (2, 2)

    # 物化视图已随写入自动预聚合（首次写入后校验，避免重复写入的副本影响计数）
    mv = client.query(
        "SELECT sum(record_count), round(sum(value_sum), 1) "
        "FROM education.education_stat_country_year_mv"
    ).result_rows[0]
    assert (mv[0], float(mv[1])) == (2, 195.5)

    # 幂等：重复写入同一批 -> 物理行数翻倍，OPTIMIZE FINAL 合并后回到基线
    k2c.insert_batch(client, records)
    before = client.query("SELECT count() FROM education.education_stat_dwd").result_rows[0][0]
    client.command("OPTIMIZE TABLE education.education_stat_dwd FINAL")
    after, uniq_after = client.query(
        "SELECT count(), uniqExact(event_id) FROM education.education_stat_dwd"
    ).result_rows[0]
    assert before == 4
    assert (after, uniq_after) == (2, 2)

    # 分区与排序键按 year 生效
    parts = client.query(
        "SELECT DISTINCT partition FROM system.parts "
        "WHERE table = 'education_stat_dwd' AND active"
    ).result_rows
    assert ("2024",) in parts
    client.close()
