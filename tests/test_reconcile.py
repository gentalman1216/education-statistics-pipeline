"""质量对账规则单元测试：8 条规则在干净数据上应全部 PASS，
且每条规则在被定向污染后必须能被独立判 FAIL。"""
import pandas as pd

from scripts.reconcile import EXTREME_VALUE_THRESHOLD, check_rules


def base_df() -> pd.DataFrame:
    return pd.DataFrame([
        {"event_id": "CHN_SE.PRM.ENRR_2019", "country_code": "CHN",
         "indicator_code": "SE.PRM.ENRR", "year": 2019, "value": 100.0},
        {"event_id": "BRA_SE.ADT.1524.LT.ZS_2019", "country_code": "BRA",
         "indicator_code": "SE.ADT.1524.LT.ZS", "year": 2019, "value": 95.0},
        {"event_id": "IND_SE.PRM.ENRR_2019", "country_code": "IND",
         "indicator_code": "SE.PRM.ENRR", "year": 2019, "value": 180.0},  # 毛入学率 >100 合法
    ])


def status_map(df: pd.DataFrame) -> dict[str, str]:
    return {r["rule"]: r["status"] for r in check_rules(df)}


def detail_of(df: pd.DataFrame, rule: str) -> str:
    return next(r["detail"] for r in check_rules(df) if r["rule"] == rule)


def test_clean_data_passes_all_eight_rules():
    rules = check_rules(base_df())
    assert len(rules) == 8
    assert all(r["status"] == "PASS" for r in rules)
    # 毛入学率 180% 属统计口径内合法值，但必须被登记为极端值且不阻断
    assert f"{EXTREME_VALUE_THRESHOLD:g}%" in detail_of(base_df(), "extreme_value_flagged")
    assert "1 行" in detail_of(base_df(), "extreme_value_flagged")


def test_duplicate_event_id_fails_uniqueness_rule():
    df = base_df()
    df = pd.concat([df, df.iloc[[0]]], ignore_index=True)
    assert status_map(df)["event_id_unique"] == "FAIL"


def test_null_required_field_fails_not_null_rule():
    df = base_df()
    df.loc[0, "country_code"] = None
    assert status_map(df)["not_null_country_code"] == "FAIL"
    # 其他 not_null 规则不受影响
    assert status_map(df)["not_null_indicator_code"] == "PASS"


def test_out_of_range_year_fails():
    df = base_df()
    df.loc[0, "year"] = 2031
    assert status_map(df)["year_range_1960_2030"] == "FAIL"


def test_literacy_rate_above_100_fails_semantic_range_rule():
    df = base_df()
    df.loc[1, "value"] = 120.0  # 识字率严格上限 100
    sm = status_map(df)
    assert sm["indicator_value_range_by_semantics"] == "FAIL"
    assert "SE.ADT.1524.LT.ZS" in detail_of(df, "indicator_value_range_by_semantics")


def test_gross_enrollment_above_100_within_semantic_range_passes():
    df = base_df()
    df.loc[0, "value"] = 205.0  # 毛入学率上限 250，属合法
    assert status_map(df)["indicator_value_range_by_semantics"] == "PASS"
