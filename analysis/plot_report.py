"""分析与可视化静态图输出（王晓负责：趋势、相关性、排行、聚类图表）。

读取离线导入生成的 ODS 长表，输出 4 张 PNG 图表，供个人报告与答辩材料使用：
- 01_trend.png        全球教育指标年度趋势
- 02_correlation.png  教育指标相关性热力图
- 03_ranking.png      最新年份小学入学率 Top20 国家排行
- 04_cluster.png      教育发展水平聚类分布（K-Means）
"""
import sys
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

try:
    from sklearn.cluster import KMeans
    HAS_SKLEARN = True
except ImportError:  # 无 scikit-learn 时降级为内置 K-Means，保证图表可复现产出
    HAS_SKLEARN = False

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import config as cfg


def fallback_kmeans(X: np.ndarray, k: int, seed: int = 42, iters: int = 50) -> np.ndarray:
    """内置 K-Means（多次随机重启取最小 SSE），用于无 scikit-learn 环境的降级路径。"""
    rng = np.random.default_rng(seed)
    best_inertia, best_labels = None, None
    for _ in range(10):
        centers = X[rng.choice(len(X), k, replace=False)].copy()
        for _ in range(iters):
            dist = ((X[:, None, :] - centers[None, :, :]) ** 2).sum(axis=2)
            labels = dist.argmin(axis=1)
            new_centers = centers.copy()
            for j in range(k):
                member = labels == j
                if member.any():
                    new_centers[j] = X[member].mean(axis=0)
            if np.allclose(new_centers, centers):
                break
            centers = new_centers
        dist = ((X[:, None, :] - centers[None, :, :]) ** 2).sum(axis=2)
        inertia = dist.min(axis=1).sum()
        if best_inertia is None or inertia < best_inertia:
            best_inertia, best_labels = inertia, labels
    return best_labels

plt.rcParams["font.sans-serif"] = ["SimHei", "Microsoft YaHei", "SimSun"]
plt.rcParams["axes.unicode_minus"] = False
OUT = cfg.BASE_DIR / "output"
OUT.mkdir(exist_ok=True)


def main():
    df = pd.read_csv(cfg.DATA_DIR / "education_stat_ods.csv", encoding="utf-8-sig")
    df = df[df["indicator_code"].isin(cfg.INDICATORS)].copy()
    df["year"] = df["year"].astype(int)
    df["value"] = pd.to_numeric(df["value"], errors="coerce")
    df = df.dropna(subset=["value"])
    print(f"有效记录数={len(df)} 国家数={df['country_code'].nunique()} "
          f"年份={df['year'].min()}-{df['year'].max()}")

    # 图 1：全球教育指标年度趋势
    years = sorted(df["year"].unique())
    trend = df.groupby(["indicator_code", "year"])["value"].mean().unstack("year")
    fig, ax = plt.subplots(figsize=(9, 4.6), dpi=160)
    for code, name in cfg.INDICATORS.items():
        if code in trend.index:
            ax.plot(years, trend.loc[code].reindex(years), marker="o", markersize=3, label=name)
    ax.set_title("全球教育指标年度趋势（2010—2024）", fontsize=13)
    ax.set_xlabel("年份")
    ax.set_ylabel("指标均值（%）")
    ax.grid(alpha=.3)
    ax.legend(fontsize=8, loc="best")
    fig.tight_layout()
    fig.savefig(OUT / "01_trend.png")
    plt.close(fig)

    # 图 2：指标相关性热力图
    pivot = df.pivot_table(index=["country_code", "year"], columns="indicator_code",
                           values="value", aggfunc="mean").dropna()
    corr = pivot.corr()
    short = {c: cfg.INDICATORS[c] for c in corr.columns}
    labels = [short[c] for c in corr.columns]
    fig, ax = plt.subplots(figsize=(8.6, 6.2), dpi=160)
    im = ax.imshow(corr.values, cmap="RdBu_r", vmin=-1, vmax=1)
    ax.set_xticks(range(len(labels)))
    ax.set_xticklabels(labels, rotation=35, ha="right", fontsize=8)
    ax.set_yticks(range(len(labels)))
    ax.set_yticklabels(labels, fontsize=8)
    for i in range(len(labels)):
        for j in range(len(labels)):
            ax.text(j, i, f"{corr.values[i, j]:.2f}", ha="center", va="center", fontsize=8)
    ax.set_title("教育统计指标相关性热力图", fontsize=13)
    fig.colorbar(im, ax=ax, shrink=.8)
    fig.tight_layout()
    fig.savefig(OUT / "02_correlation.png")
    plt.close(fig)

    # 图 3：最新年份小学入学率 Top20 国家排行
    latest = int(df["year"].max())
    key = "SE.PRM.ENRR"
    rank = df[(df["year"] == latest) & (df["indicator_code"] == key)].sort_values("value", ascending=False).head(20)
    fig, ax = plt.subplots(figsize=(9.2, 5.2), dpi=160)
    ax.barh(rank["country_name"][::-1], rank["value"][::-1], color="#3b6fb6")
    ax.set_title(f"{latest} 年小学入学率 Top20 国家", fontsize=13)
    ax.set_xlabel("毛入学率（%）")
    ax.grid(axis="x", alpha=.3)
    fig.tight_layout()
    fig.savefig(OUT / "03_ranking.png")
    plt.close(fig)

    # 图 4：教育发展水平聚类分布
    recent = df[df["year"] >= latest - 2].groupby(
        ["country_code", "indicator_code"])["value"].mean().unstack().dropna()
    c1, c2 = list(recent.columns)[:2]
    X = recent[[c1, c2]].values
    k = min(4, len(recent))
    if HAS_SKLEARN:
        labels = KMeans(n_clusters=k, random_state=42, n_init=10).fit_predict(X)
        algo = "K-Means"
    else:
        labels = fallback_kmeans(X, k)
        algo = "内置K-Means"
    fig, ax = plt.subplots(figsize=(8.6, 5.2), dpi=160)
    for c in range(k):
        pts = X[labels == c]
        ax.scatter(pts[:, 0], pts[:, 1], s=42, alpha=.82, label=f"cluster_{c}")
    ax.set_title(f"教育发展水平聚类分布（{algo}, k={k}）", fontsize=13)
    ax.set_xlabel(cfg.INDICATORS.get(c1, c1))
    ax.set_ylabel(cfg.INDICATORS.get(c2, c2))
    ax.grid(alpha=.3)
    ax.legend(fontsize=9)
    fig.tight_layout()
    fig.savefig(OUT / "04_cluster.png")
    plt.close(fig)

    (OUT / "plot_summary.txt").write_text(
        f"有效记录数={len(df)}\n国家数={df['country_code'].nunique()}\n"
        f"年份范围={df['year'].min()}-{df['year'].max()}\n"
        f"相关性矩阵:\n{corr.round(3).to_string()}\n聚类样本={len(recent)} 国家, k={k}\n",
        encoding="utf-8")
    print("图表已输出至:", OUT)


if __name__ == "__main__":
    main()
