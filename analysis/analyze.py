"""数据分析与可视化（对应题目第5、6项）：
宽表转规范长表、缺失与口径处理、指标相关性、跨国比较、趋势分析、发展水平聚类。
图表：国家趋势折线、指标相关性热力图、区域对比柱状、聚类结果看板。
"""
import argparse
import sys
from pathlib import Path

import clickhouse_connect
import pandas as pd
from pyecharts import options as opts
from pyecharts.charts import Bar, HeatMap, Line, Scatter

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import config as cfg

OUT = cfg.BASE_DIR / "output"
OUT.mkdir(exist_ok=True)


def load_data(use_clickhouse: bool = True) -> pd.DataFrame:
    if use_clickhouse:
        client = clickhouse_connect.get_client(
            host=cfg.CH_HOST, port=cfg.CH_PORT, username=cfg.CH_USER, password=cfg.CH_PASSWORD
        )
        df = client.query_df(
            "SELECT country_code, country_name, indicator_code, indicator_name, year, value "
            f"FROM {cfg.CH_DB}.education_stat_dwd WHERE value IS NOT NULL"
        )
        client.close()
    else:
        df = pd.read_csv(cfg.DATA_DIR / "education_stat_ods.csv")
    return df


def analyze(df: pd.DataFrame):
    # 缺失年份与口径统一：仅保留课程关注的 6 个指标
    df = df[df["indicator_code"].isin(cfg.INDICATORS)].copy()
    df["year"] = df["year"].astype(int)
    df["value"] = pd.to_numeric(df["value"], errors="coerce")
    df = df.dropna(subset=["value"])
    log_lines = [f"有效记录数: {len(df)}", f"国家数: {df['country_code'].nunique()}",
                 f"年份范围: {df['year'].min()}-{df['year'].max()}"]

    # 1) 全球指标年度趋势
    trend = df.groupby(["indicator_code", "year"])["value"].mean().reset_index()
    line = Line(init_opts=opts.InitOpts(width="1000px", height="500px"))
    line.add_xaxis(sorted(df["year"].unique().tolist()))
    for code in cfg.INDICATORS:
        sub = trend[trend["indicator_code"] == code].set_index("year")["value"]
        line.add_yaxis(cfg.INDICATORS[code], [round(float(sub.get(y, 0)), 2)
                                              for y in sorted(df["year"].unique())])
    line.set_global_opts(title_opts=opts.TitleOpts(title="全球教育指标年度趋势"),
                         tooltip_opts=opts.TooltipOpts(trigger="axis"))
    line.render(str(OUT / "01_trend.html"))

    # 2) 指标相关性热力图（按国家-年份对齐宽表）
    pivot = df.pivot_table(index=["country_code", "year"], columns="indicator_code",
                           values="value", aggfunc="mean").dropna()
    corr = pivot.corr().round(3)
    heat = HeatMap(init_opts=opts.InitOpts(width="900px", height="600px"))
    codes = list(corr.columns)
    heat.add_xaxis(codes)
    heat.add_yaxis("", [(c, r, float(corr.loc[r, c])) for r in codes for c in codes])
    heat.set_global_opts(title_opts=opts.TitleOpts(title="教育指标相关性热力图"),
                         visualmap_opts=opts.VisualMapOpts(min_=-1, max_=1, is_calculable=True))
    heat.render(str(OUT / "02_correlation.html"))
    log_lines.append("指标相关性矩阵:\n" + corr.to_string())

    # 3) 最新年份各国指标排行（柱状图）
    latest = int(df["year"].max())
    key_ind = "SE.PRM.ENRR" if "SE.PRM.ENRR" in cfg.INDICATORS else list(cfg.INDICATORS)[0]
    rank = df[(df["year"] == latest) & (df["indicator_code"] == key_ind)]
    rank = rank.sort_values("value", ascending=False).head(20)
    bar = Bar(init_opts=opts.InitOpts(width="1100px", height="600px"))
    bar.add_xaxis(rank["country_name"].tolist())
    bar.add_yaxis(cfg.INDICATORS[key_ind], [round(float(v), 2) for v in rank["value"]])
    bar.set_global_opts(title_opts=opts.TitleOpts(title=f"{latest}年 {cfg.INDICATORS[key_ind]} Top20"))
    bar.render(str(OUT / "03_ranking.html"))

    # 4) 教育发展水平聚类（K-Means，按国家最新年份指标均值）
    try:
        from sklearn.cluster import KMeans
        latest_df = df[df["year"] >= latest - 2].groupby(
            ["country_code", "country_name", "indicator_code"])["value"].mean().unstack().dropna()
        if len(latest_df) >= 5:
            X = latest_df.values
            k = min(4, len(latest_df))
            labels = KMeans(n_clusters=k, random_state=42, n_init=10).fit_predict(X)
            scatter = Scatter(init_opts=opts.InitOpts(width="900px", height="550px"))
            c1, c2 = list(latest_df.columns)[:2]
            scatter.add_xaxis([round(float(latest_df[c1].iloc[i]), 2) for i in range(len(latest_df))])
            for c in range(k):
                idx = [i for i, lab in enumerate(labels) if lab == c]
                scatter.add_yaxis(
                    f"cluster_{c}",
                    [round(float(latest_df[c2].iloc[i]), 2) for i in idx],
                )
            scatter.set_global_opts(title_opts=opts.TitleOpts(title="教育发展水平聚类分布"),
                                    xaxis_opts=opts.AxisOpts(name=c1),
                                    yaxis_opts=opts.AxisOpts(name=c2))
            scatter.render(str(OUT / "04_cluster.html"))
            log_lines.append(f"聚类完成: {k} 类, 样本国家 {len(latest_df)} 个")
    except ImportError:
        log_lines.append("未安装 scikit-learn，跳过聚类图（pip install scikit-learn 后可启用）")

    (OUT / "analysis_summary.txt").write_text("\n".join(log_lines), encoding="utf-8")
    print("\n".join(log_lines))
    print(f"图表已输出至: {OUT}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--from-csv", action="store_true", help="从ODS CSV读取而非ClickHouse")
    args = ap.parse_args()
    analyze(load_data(use_clickhouse=not args.from_csv))
