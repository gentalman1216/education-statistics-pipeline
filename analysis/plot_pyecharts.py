"""分析与可视化交互式图输出（pyecharts / ECharts，对应任务书三(6)）。

读取 ODS 长表，输出 4 张交互式 HTML 图 + 1 个汇总页，与 matplotlib 静态 PNG 互为补充：
- pyecharts_01_trend.html        年度趋势折线图
- pyecharts_02_correlation.html  指标相关性热力图
- pyecharts_03_ranking.html      最新年份小学入学率排行柱状图
- pyecharts_04_cluster.html      教育发展水平聚类散点图
- pyecharts_all.html             四图汇总页（Page 顺序布局）
"""
import re
import sys
from pathlib import Path

import pandas as pd
from pyecharts import options as opts
from pyecharts.charts import Bar, HeatMap, Line, Page, Scatter
from pyecharts.globals import ThemeType

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import config as cfg
from analysis.plot_report import fallback_kmeans

try:
    from sklearn.cluster import KMeans
    HAS_SKLEARN = True
except ImportError:
    HAS_SKLEARN = False

OUT = cfg.BASE_DIR / "output"
OUT.mkdir(exist_ok=True)


def load_ods() -> pd.DataFrame:
    df = pd.read_csv(cfg.DATA_DIR / "education_stat_ods.csv", encoding="utf-8-sig")
    df = df[df["indicator_code"].isin(cfg.INDICATORS)].copy()
    df["year"] = df["year"].astype(int)
    df["value"] = pd.to_numeric(df["value"], errors="coerce")
    return df.dropna(subset=["value"])


def chart_trend(df: pd.DataFrame) -> Line:
    years = sorted(df["year"].unique())
    trend = df.groupby(["indicator_code", "year"])["value"].mean().unstack("year")
    line = Line(init_opts=opts.InitOpts(theme=ThemeType.LIGHT, width="960px", height="480px"))
    line.add_xaxis([str(y) for y in years])
    for code, name in cfg.INDICATORS.items():
        if code in trend.index:
            line.add_yaxis(name, [round(float(v), 2) if pd.notna(v) else None
                                  for v in trend.loc[code].reindex(years)],
                           symbol_size=5, is_smooth=False)
    line.set_global_opts(
        title_opts=opts.TitleOpts(title="全球教育指标年度趋势（2010—2024）", subtitle="数据来源：世界银行 ODS 长表"),
        tooltip_opts=opts.TooltipOpts(trigger="axis"),
        legend_opts=opts.LegendOpts(type_="scroll", pos_top="bottom"),
        yaxis_opts=opts.AxisOpts(name="指标均值（%）"),
    )
    return line


def chart_correlation(df: pd.DataFrame) -> tuple[HeatMap, pd.DataFrame]:
    pivot = df.pivot_table(index=["country_code", "year"], columns="indicator_code",
                           values="value", aggfunc="mean").dropna()
    corr = pivot.corr()
    short = {c: cfg.INDICATORS[c] for c in corr.columns}
    labels = [short[c] for c in corr.columns]
    data = [[j, i, round(float(corr.iloc[i, j]), 3)]
            for i in range(len(labels)) for j in range(len(labels))]
    hm = HeatMap(init_opts=opts.InitOpts(theme=ThemeType.LIGHT, width="960px", height="560px"))
    hm.add_xaxis(labels)
    hm.add_yaxis("Pearson 相关系数", labels, data,
                 label_opts=opts.LabelOpts(is_show=True, position="inside", font_size=10))
    hm.set_global_opts(
        title_opts=opts.TitleOpts(title="教育统计指标相关性热力图"),
        visualmap_opts=opts.VisualMapOpts(min_=-1, max_=1, orient="vertical",
                                          pos_left="right", is_calculable=True),
        xaxis_opts=opts.AxisOpts(axislabel_opts=opts.LabelOpts(rotate=32)),
        yaxis_opts=opts.AxisOpts(is_inverse=True),
        tooltip_opts=opts.TooltipOpts(formatter="{b} ↔ {c}: {d}"),
    )
    return hm, corr


def chart_ranking(df: pd.DataFrame) -> Bar:
    latest = int(df["year"].max())
    key = "SE.PRM.ENRR"
    rank = df[(df["year"] == latest) & (df["indicator_code"] == key)] \
        .sort_values("value", ascending=False).head(20)
    bar = Bar(init_opts=opts.InitOpts(theme=ThemeType.LIGHT, width="960px", height="560px"))
    bar.add_xaxis(rank["country_name"].tolist()[::-1])
    bar.add_yaxis("小学毛入学率（%）", [round(float(v), 2) for v in rank["value"]][::-1],
                  label_opts=opts.LabelOpts(position="right", formatter="{c}%"))
    bar.reversal_axis()
    bar.set_global_opts(
        title_opts=opts.TitleOpts(title=f"{latest} 年小学入学率 Top20 国家"),
        xaxis_opts=opts.AxisOpts(name="毛入学率（%）"),
        tooltip_opts=opts.TooltipOpts(trigger="axis", axis_pointer_type="shadow"),
    )
    return bar


def chart_cluster(df: pd.DataFrame):
    latest = int(df["year"].max())
    recent = df[df["year"] >= latest - 2].groupby(
        ["country_code", "indicator_code"])["value"].mean().unstack().dropna()
    c1, c2 = list(recent.columns)[:2]
    X = recent[[c1, c2]].values
    k = min(4, len(recent))
    if HAS_SKLEARN:
        labels = KMeans(n_clusters=k, random_state=42, n_init=10).fit_predict(X)
    else:
        labels = fallback_kmeans(X, k)

    sc = Scatter(init_opts=opts.InitOpts(theme=ThemeType.LIGHT, width="960px", height="540px"))
    sc.add_xaxis([])
    for c in range(k):
        pts = recent.iloc[labels == c]
        items = [{"name": str(idx), "value": [round(float(x), 2), round(float(y), 2)]}
                 for idx, x, y in zip(pts.index, pts[c1], pts[c2])]
        sc.add_yaxis(f"cluster_{c}", items, symbol_size=10)
    sc.set_global_opts(
        title_opts=opts.TitleOpts(title="教育发展水平聚类分布（K-Means，k=4）"),
        xaxis_opts=opts.AxisOpts(type_="value", name=cfg.INDICATORS.get(c1, c1)),
        yaxis_opts=opts.AxisOpts(type_="value", name=cfg.INDICATORS.get(c2, c2)),
        tooltip_opts=opts.TooltipOpts(formatter="{b}<br/>[x, y] = {c}"),
        legend_opts=opts.LegendOpts(pos_top="bottom"),
    )
    return sc, len(recent)


def main():
    df = load_ods()
    print(f"有效记录数={len(df)} 国家数={df['country_code'].nunique()} "
          f"年份={df['year'].min()}-{df['year'].max()}")

    line = chart_trend(df)
    hm, corr = chart_correlation(df)
    bar = chart_ranking(df)
    sc, n_country = chart_cluster(df)

    names = ["pyecharts_01_trend.html", "pyecharts_02_correlation.html",
             "pyecharts_03_ranking.html", "pyecharts_04_cluster.html"]
    for name, chart in zip(names, [line, hm, bar, sc]):
        chart.render(str(OUT / name))

    page = Page(layout=Page.SimplePageLayout)
    page.add(line, hm, bar, sc)
    page.render(str(OUT / "pyecharts_all.html"))

    # 若同目录已放置本地 echarts.min.js，则替换 CDN 引用，保证离线双击即可查看
    if (OUT / "echarts.min.js").exists():
        for name in names + ["pyecharts_all.html"]:
            p = OUT / name
            html = p.read_text(encoding="utf-8")
            html = re.sub(r'<script[^>]+src="[^"]*echarts[^"]*\.js"[^>]*></script>',
                          '<script src="echarts.min.js"></script>', html)
            p.write_text(html, encoding="utf-8")

    (OUT / "pyecharts_summary.txt").write_text(
        f"有效记录数={len(df)}\n国家数={df['country_code'].nunique()}\n"
        f"年份范围={df['year'].min()}-{df['year'].max()}\n"
        f"相关性矩阵:\n{corr.round(3).to_string()}\n聚类样本={n_country} 国家, k=4\n",
        encoding="utf-8")
    print("交互式 ECharts 图已输出至:", OUT)


if __name__ == "__main__":
    main()
