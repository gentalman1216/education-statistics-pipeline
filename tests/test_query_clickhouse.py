"""存储方式2 交付件：多维筛选与排行查询 单元 + chdb 集成测试。"""
import pytest

from storage import query_clickhouse as qc


def test_build_where_builds_parameterised_clauses():
    where, params = qc.build_where("se.prm.enrr, SE.SEC.ENRR", 2015, 2020, "china")
    assert "year >= {yf:UInt16}" in where and "year <= {yt:UInt16}" in where
    assert "indicator_code IN ({ind0:String}, {ind1:String})" in where
    assert "positionCaseInsensitive(country_name, {kw:String})" in where
    assert params == {"yf": 2015, "yt": 2020, "ind0": "SE.PRM.ENRR",
                      "ind1": "SE.SEC.ENRR", "kw": "china"}


def test_build_where_without_country_or_indicator():
    where, params = qc.build_where("", 2010, 2024)
    assert "indicator_code" not in where
    assert "positionCaseInsensitive" not in where
    assert params == {"yf": 2010, "yt": 2024}


@pytest.mark.integration
def test_aggregate_and_ranking_on_chdb(tmp_path):
    pytest.importorskip("chdb")
    import clickhouse_connect

    from storage import init_clickhouse as ich
    from streaming import kafka_to_clickhouse as k2c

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
         "value": 120.0, "unit": "percent", "batch_id": "B1", "source": "test",
         "collect_time": "2026-01-01T00:00:00"},
        {"event_id": "CHN_SE.PRM.ENRR_2023", "country_code": "CHN", "country_name": "China",
         "indicator_code": "SE.PRM.ENRR", "indicator_name": "Enrollment", "year": 2023,
         "value": 90.0, "unit": "percent", "batch_id": "B1", "source": "test",
         "collect_time": "2026-01-01T00:00:00"},
    ]
    assert k2c.insert_batch(client, records) == 3

    # 多维筛选：指标 + 年份区间 -> 均值 / 记录数 / 国家数
    _, rows = qc.query_aggregate(client, "SE.PRM.ENRR", 2023, 2024)
    assert rows == [("SE.PRM.ENRR", 2023, 90.0, 1, 1), ("SE.PRM.ENRR", 2024, 110.0, 2, 2)]

    # 国家关键字过滤：只命中 China
    _, cn_rows = qc.query_aggregate(client, "SE.PRM.ENRR", 2023, 2024, "china")
    assert [r[1] for r in cn_rows] == [2023, 2024]
    assert all(r[4] == 1 for r in cn_rows)

    # 排行：走物化视图，Brazil 120 > China 100，记录数回明细表取真实值
    _, rank = qc.query_ranking(client, "SE.PRM.ENRR", 2024, top=5)
    assert [(r[0], r[1], r[3]) for r in rank] == [(1, "BRA", 120.0), (2, "CHN", 100.0)]
    assert [r[4] for r in rank] == [1, 1]

    # 无匹配时返回空结果而不是抛错
    _, empty = qc.query_ranking(client, "SE.TER.ENRR", 2024, top=3)
    assert empty == []
    client.close()
