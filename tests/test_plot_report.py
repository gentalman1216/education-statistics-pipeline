"""分析与可视化（图 1~图 4）冒烟测试：用合成 ODS 验证四张图可正常产出。"""
import pandas as pd

import config as cfg
from analysis import plot_report


def _synthetic_ods() -> pd.DataFrame:
    rows = []
    countries = {"CHN": 100.0, "BRA": 90.0, "IND": 80.0}
    indicators = ["SE.PRM.ENRR", "SE.SEC.ENRR"]
    for yi, year in enumerate([2022, 2023, 2024]):
        for code, base in countries.items():
            for ii, ind in enumerate(indicators):
                rows.append({
                    "event_id": f"{code}_{ind}_{year}",
                    "country_code": code, "country_name": code,
                    "indicator_code": ind, "indicator_name": ind,
                    "year": year, "value": base + yi + ii * 5,
                    "batch_id": "T", "source": "test",
                    "collect_time": "2026-01-01T00:00:00",
                })
    return pd.DataFrame(rows)


def test_plot_report_generates_four_charts(tmp_path, monkeypatch):
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    _synthetic_ods().to_csv(data_dir / "education_stat_ods.csv", index=False, encoding="utf-8-sig")

    out_dir = tmp_path / "output"
    out_dir.mkdir()
    monkeypatch.setattr(cfg, "DATA_DIR", data_dir)
    monkeypatch.setattr(plot_report, "OUT", out_dir)

    plot_report.main()

    for name in ("01_trend.png", "02_correlation.png", "03_ranking.png", "04_cluster.png"):
        chart = out_dir / name
        assert chart.exists(), f"缺少图表: {name}"
        assert chart.stat().st_size > 5_000, f"图表过小，疑似空白: {name}"
    assert (out_dir / "plot_summary.txt").exists()
