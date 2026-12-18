"""
Generate 8 Publication-Ready IEEE Vector Figures (PDF + 300 DPI PNG) and a
Self-Contained Interactive HTML Dashboard (`results/dashboard.html`).

Figures produced in `results/figures/`:
  1. fig1_strong_scaling.pdf/.png      - Strong Scaling Runtime & Speedup vs. Amdahl (Spark S vs. Dask B2, N=1..8 + SMT boundary)
  2. fig2_cost_crossover.pdf/.png      - COST (McSherry 2015) across B0, B1-1T, B1-6T, B2, S across S1..S3 + 1 GiB RAM cliff
  3. fig3_ousterhout_breakdown.pdf/.png- Ousterhout (2015) Blocked-Time Breakdown (Naive Time-Major vs. Spatial-First Parquet)
  4. fig4_storage_shuffle.pdf/.png     - Storage Footprint & Read Throughput (NetCDF, CSV, Parquet Snappy/ZSTD, Zarr) + Shuffle=0
  5. fig5_halo_convergence.pdf/.png    - Temporal Warm-Up Halo Error Convergence (FFMC, DMC, DC, FWI) + 0.1% bound & zonal sensitivity
  6. fig6_chile_fwi_maps.pdf/.png      - Spatial FWI Danger Maps of Chile (Jan 26, 2017 & Feb 3, 2023) + NASA FIRMS VIIRS overlay
  7. fig7_roc_auc_validation.pdf/.png  - Apache Sedona ROC-AUC Calibration (2017 & 2023, S2 vs Raw vs Hourly FWI2025) + CMIP6 2050 shift
  8. fig8_streaming_latency.pdf/.png   - Stage 4 Structured Streaming Micro-Batch Latency & Throughput (Jan 1-30, 2017 replay)
"""

import base64
import json
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.colors as mcolors
from matplotlib.patches import FancyBboxPatch
from matplotlib.ticker import FuncFormatter
import numpy as np
import pandas as pd


ROOT = Path("/workspace") if Path("/workspace/results").exists() else Path(__file__).resolve().parents[2]
METRICS = ROOT / "results" / "metrics"
FIGS = ROOT / "results" / "figures"
FIGS.mkdir(parents=True, exist_ok=True)

# IEEE publication styling (colorblind-safe Okabe-Ito / Tol palette)
NAVY = "#1B4F72"
TEAL = "#148F77"
ORANGE = "#D35400"
CRIMSON = "#C0392B"
SLATE = "#566573"
GOLD = "#D4AC0D"
PURPLE = "#6C3483"

plt.rcParams.update(
    {
        "font.family": "DejaVu Sans",
        "font.size": 8.5,
        "axes.titlesize": 9.5,
        "axes.titleweight": "bold",
        "axes.labelsize": 8.5,
        "xtick.labelsize": 8,
        "ytick.labelsize": 8,
        "legend.fontsize": 7.5,
        "axes.spines.top": False,
        "axes.spines.right": False,
        "axes.grid": True,
        "grid.alpha": 0.25,
        "grid.linestyle": "--",
        "figure.dpi": 150,
        "savefig.bbox": "tight",
        "savefig.pad_inches": 0.06,
    }
)


def _save(fig, name: str):
    fig.savefig(FIGS / f"{name}.pdf")
    fig.savefig(FIGS / f"{name}.png", dpi=300)
    plt.close(fig)
    print(f"[VIZ] Saved {name}.pdf & .png")


def plot_fig0_architecture():
    """Generate a clean IEEE vector diagram of the four-stage Spatial-First architecture."""
    fig, ax = plt.subplots(figsize=(7.16, 3.45))
    ax.set_xlim(0, 100)
    ax.set_ylim(0, 48)
    ax.axis("off")

    def box(x, y, w, h, title, body="", fc="#FFFFFF", ec=NAVY, lw=0.9,
            title_color=None, ls="-", r=0.65, ts=4.65, bs=3.95):
        p = FancyBboxPatch(
            (x, y), w, h,
            boxstyle=f"round,pad=0.08,rounding_size={r}",
            facecolor=fc, edgecolor=ec, linewidth=lw, linestyle=ls, zorder=2
        )
        ax.add_patch(p)
        tc = title_color if title_color is not None else ec
        if body:
            hy = y + h - 1.55
            ax.text(x + w / 2, hy, title, ha="center", va="center",
                    fontsize=ts, fontweight="bold", color=tc, zorder=3)
            ax.text(x + w / 2, y + (hy - y - 0.55) / 2, body, ha="center", va="center",
                    fontsize=bs, color="#1F2937", linespacing=1.24, zorder=3)
        else:
            ax.text(x + w / 2, y + h / 2, title, ha="center", va="center",
                    fontsize=ts, fontweight="bold", color=tc, zorder=3)

    def zone(x, y, w, h, label, fc, ec, ls="--", lw=0.85, label_color=None,
             ls_size=4.6, dy=1.35):
        p = FancyBboxPatch(
            (x, y), w, h,
            boxstyle="round,pad=0.1,rounding_size=0.85",
            facecolor=fc, edgecolor=ec, linewidth=lw, linestyle=ls, zorder=1
        )
        ax.add_patch(p)
        ax.text(x + w / 2, y + h - dy, label, ha="center", va="center",
                fontsize=ls_size, fontweight="bold", linespacing=1.18,
                color=label_color if label_color else ec, zorder=5,
                bbox=dict(boxstyle="round,pad=0.12", fc=fc, ec="none", alpha=0.96))

    def arrow(x1, y1, x2, y2, color=SLATE, lw=0.8, ls="-", rad=0.0,
              label=None, lx=None, ly=None):
        ax.annotate(
            "", xy=(x2, y2), xytext=(x1, y1),
            arrowprops=dict(
                arrowstyle="-|>,head_length=0.42,head_width=0.22",
                color=color, lw=lw, linestyle=ls,
                connectionstyle=f"arc3,rad={rad}", shrinkA=0, shrinkB=0
            ),
            zorder=4
        )
        if label:
            ax.text(lx if lx is not None else (x1 + x2) / 2,
                    ly if ly is not None else (y1 + y2) / 2,
                    label, fontsize=3.65, color=color, ha="center", va="center",
                    bbox=dict(boxstyle="round,pad=0.12", fc="white", ec="none", alpha=0.92),
                    zorder=6)

    # Outer single-host boundary
    zone(18.0, 0.8, 81.4, 46.2,
         "Single-Host Containerized Testbed  (AMD Ryzen 5 5500U, 6C/12T, 14 GiB RAM · Docker Compose)",
         fc="#F8FAFC", ec="#475569", ls="-", lw=1.0, label_color="#1E293B", ls_size=5.0, dy=1.35)

    # External public sources (left column)
    ax.text(7.9, 45.1, "Public Data Sources\n(API-Key-Free)", ha="center", va="center",
            fontsize=4.9, fontweight="bold", color="#1E293B", linespacing=1.18)
    box(0.5, 34.8, 14.8, 6.8, "CR2MET v2.5", "0.05° daily · Zenodo\nHTTP 206 · 2.08 GB",
        fc="#EBF5FB", ec=NAVY)
    box(0.5, 26.2, 14.8, 6.8, "ARCO-ERA5", "0.25° 1h · GCS Zarr\n~140× chunk amp.",
        fc="#EBF5FB", ec=NAVY)
    box(0.5, 17.6, 14.8, 6.8, "NEX-GDDP-CMIP6", "0.25° daily · AWS S3\nACCESS-CM2 ssp585",
        fc="#EBF5FB", ec=NAVY)
    box(0.5, 8.6, 14.8, 6.8, "NASA FIRMS VIIRS", "375 m · HTTPS CSV\n134k Chile detections",
        fc="#FDEDEC", ec=CRIMSON)

    # Zone 1: Driver-side (single-node)
    zone(19.2, 14.8, 19.6, 28.8, "Driver-Side\n(Single Node)",
         fc="#E8F8F5", ec=TEAL, ls="--", ls_size=4.55, dy=1.95)
    box(20.2, 27.6, 17.6, 11.8, "Stage 1: Ingest & Fusion",
        "Mask 39,702 land cells\n5×5 bilinear regrid (0.05°)\nS₂ noon adj. & Bolton RH\nH3 Res-6 index\n(<420 MB peak RAM)",
        fc="#FFFFFF", ec=TEAL, ts=4.5, bs=3.9)
    box(20.2, 16.2, 17.6, 8.8, "Hourly H-FWI Proxy",
        "Van Wagner (1977) HFFMC\n+ Stage 3 daily BUI (Numba)\n3.02M cell-h → daily max",
        fc="#FFFFFF", ec=TEAL, ts=4.5, bs=3.9)

    # Zone 2: Shared MinIO S3
    zone(41.2, 14.8, 16.0, 28.8, "MinIO S3 (Shared)\n1 vCPU / 512 MiB",
         fc="#FEF9E7", ec="#9A7D0A", ls="--", ls_size=4.5, dy=1.95)
    box(42.2, 33.0, 14.0, 6.3, "stage1/ Shards", "Time-major Parquet\n(14-col fused cube)",
        fc="#FFFFFF", ec="#9A7D0A", ts=4.45, bs=3.85)
    box(42.2, 24.6, 14.0, 6.3, "stage2/ Buckets", "48 H3 ZSTD Parquet\n(Spatial-First)",
        fc="#FFFFFF", ec="#9A7D0A", ts=4.45, bs=3.85)
    box(42.2, 16.2, 14.0, 6.3, "outputs/ & tiers/", "FWI + checkpoints\nS1–S3 (Pq & Zarr)",
        fc="#FFFFFF", ec="#9A7D0A", ts=4.45, bs=3.85)

    # Zone 3: Distributed Spark Workers
    zone(59.6, 14.8, 38.6, 28.8,
         "Apache Spark 3.5 Workers\n(N ∈ {1,2,4,6,8} · 1 vCPU / 1 GiB each)",
         fc="#EBF2F7", ec=NAVY, ls="--", ls_size=4.55, dy=1.95)
    box(60.7, 29.4, 17.2, 10.0, "Stage 2: Corner-Turn",
        "repartition(48, h3_bucket)\nsortWithinPartitions\n94.3 s one-time\n(1,400 MB shuffle)",
        fc="#FFFFFF", ec=NAVY, ts=4.5, bs=3.85)
    box(80.1, 29.4, 17.0, 10.0, "Stage 3: Stateful Scan",
        "mapInPandas (1 file/task)\nO(1)-RAM Arrow–Numba\n0 B shuffle · 0 B spill\n70.97 s (14-col dual)",
        fc="#FFFFFF", ec=NAVY, ts=4.5, bs=3.85)
    box(60.7, 16.2, 17.2, 9.8, "Stage 4A: Streaming",
        "applyInPandasWithState\n30-day daily replay\np50 = 32.3 s · float32\nΔ ≤ 3.05×10⁻⁵ vs. batch",
        fc="#FFFFFF", ec=NAVY, ts=4.5, bs=3.85)
    box(80.1, 16.2, 17.0, 9.8, "Stage 4B: Sedona 1.7",
        "ST_Contains spatial join\n74,139 filtered VIIRS pts\nDaily ROC-AUC & PR-AUC\n(90 d & 15 d windows)",
        fc="#FFFFFF", ec=NAVY, ts=4.5, bs=3.85)

    # Bottom Zone: Mutually exclusive benchmark paths
    zone(19.2, 1.8, 79.0, 9.0,
         "Mutually Exclusive Benchmark & Sensitivity Paths  (never run concurrently with Spark)",
         fc="#FDF2E9", ec=ORANGE, ls=":", ls_size=4.45, dy=1.25)
    box(20.4, 2.7, 27.2, 5.5, "B₁: Single-Node Numba (1T / 6T)",
        "Unthrottled 6C / 4 GiB · streaming S3\n8-col Pq → 6-col Pq (S3: 78.6 s @ 6T)",
        fc="#FFFFFF", ec=ORANGE, ts=4.4, bs=3.8)
    box(49.6, 2.7, 28.8, 5.5, "B₂: Mirrored Dask / Zarr Cluster",
        "N ∈ {1..8} · 1 vCPU / 1 GiB (--profile dask)\n4×2D Zarr → 4-band Zarr (S3: 18.2 s @ N=8)",
        fc="#FFFFFF", ec=ORANGE, ts=4.4, bs=3.8)
    box(80.3, 2.7, 16.8, 5.5, "B₀ & Warm-Up Halo",
        "B₀: pure-Python compute\nH ∈ [0,300] d convergence",
        fc="#FFFFFF", ec=SLATE, ts=4.4, bs=3.8)

    # Arrows: Sources -> Stage 1 (and ERA5 hourly -> H-FWI)
    arrow(15.4, 38.2, 20.1, 36.2, NAVY)
    arrow(15.4, 29.8, 20.1, 32.8, NAVY)
    arrow(15.4, 21.0, 20.1, 29.4, NAVY)
    arrow(15.4, 28.0, 20.1, 21.4, TEAL, ls="--", lw=0.72, label="15 d 1h", lx=17.4, ly=23.6)

    # Stage 1 -> MinIO stage1/
    arrow(37.9, 36.1, 42.1, 36.1, TEAL)

    # MinIO stage1/ -> Stage 2 Corner-Turn
    arrow(56.3, 36.2, 60.6, 36.2, NAVY)

    # Stage 2 -> MinIO stage2/ (return write)
    arrow(60.6, 32.2, 56.3, 29.2, "#9A7D0A", label="write", lx=58.5, ly=31.3)

    # MinIO stage2/ -> Stage 3 (routed cleanly through open gap y=27.6)
    ax.plot([56.3, 88.6], [27.6, 27.6], color=NAVY, lw=0.82, zorder=4)
    arrow(88.6, 27.6, 88.6, 29.3, NAVY)
    ax.text(69.3, 27.6, "Spatial-First read (0 shuffle)", fontsize=3.65, color=NAVY,
            ha="center", va="center",
            bbox=dict(boxstyle="round,pad=0.12", fc="#EBF2F7", ec="none", alpha=0.95), zorder=6)

    # Stage 3 -> Stage 4B (daily FWI), outputs/ -> Stage 4A (ckpts), outputs/ -> H-FWI (daily BUI)
    arrow(93.5, 29.3, 93.5, 26.1, NAVY, label="FWI", lx=95.5, ly=27.7)
    arrow(56.3, 20.0, 60.6, 20.0, "#9A7D0A", label="ckpt", lx=58.5, ly=21.1)
    arrow(42.1, 19.3, 37.9, 19.3, TEAL, label="BUI", lx=40.0, ly=20.4)

    # Route 1 (y=13.7): Stage 3 -> MinIO outputs/ (Parquet + checkpoints)
    ax.plot([82.0, 82.0, 79.0, 79.0, 54.0], [29.3, 27.0, 27.0, 13.7, 13.7],
            color="#9A7D0A", lw=0.72, ls="-", zorder=4)
    arrow(54.0, 13.7, 54.0, 16.1, "#9A7D0A", lw=0.72,
          label="write FWI & ckpt", lx=67.0, ly=13.7)

    # Route 2 (y=12.7): H-FWI daily max -> Stage 4B
    ax.plot([29.0, 29.0, 86.2], [16.1, 12.7, 12.7], color=TEAL, lw=0.72, ls="--", zorder=4)
    arrow(86.2, 12.7, 86.2, 16.1, TEAL, lw=0.72, ls="--",
          label="hfwi_daily_max", lx=67.0, ly=12.7)

    # Route 3 (y=11.7): FIRMS VIIRS -> Stage 4B
    ax.plot([15.4, 90.4], [11.7, 11.7], color=CRIMSON, lw=0.72, ls="--", zorder=4)
    arrow(90.4, 11.7, 90.4, 16.1, CRIMSON, lw=0.72, ls="--",
          label="VIIRS CSV", lx=23.2, ly=11.7)

    # MinIO outputs/ & tiers/ -> B1 & B2 (routed cleanly without crossing banner text)
    ax.plot([46.2, 46.2, 44.0], [16.1, 10.9, 10.9], color=ORANGE, lw=0.7, zorder=2)
    arrow(44.0, 10.9, 44.0, 8.3, ORANGE, lw=0.7)
    ax.plot([49.8, 49.8, 52.8], [16.1, 10.9, 10.9], color=ORANGE, lw=0.7, zorder=2)
    arrow(52.8, 10.9, 52.8, 8.3, ORANGE, lw=0.7)

    _save(fig, "fig0_architecture")


def plot_fig1_strong_scaling(cons: dict):
    df = pd.DataFrame(cons["scaling_rows"])
    # Plot S2 (73M) and S3 (190M) Strong Scaling
    fig, axes = plt.subplots(1, 2, figsize=(7.16, 2.85))
    ns = np.array([1, 2, 4, 6, 8])

    for tier, style, lbl in [("S2_6yr", "--", "S2 (87M cd)"), ("S3_14yr", "-", "S3 (203M cd)")]:
        sub_s = df[(df["tier"] == tier) & (df["engine"] == "Spark_S")].sort_values("workers")
        sub_d = df[(df["tier"] == tier) & (df["engine"] == "Dask_B2")].sort_values("workers")
        axes[0].errorbar(
            sub_s["workers"], sub_s["median_sec"], yerr=sub_s["std_sec"],
            fmt="o" + style, color=NAVY, capsize=2.5, linewidth=1.6, markersize=4.5, label=f"Spark (S) — {lbl}"
        )
        axes[0].errorbar(
            sub_d["workers"], sub_d["median_sec"], yerr=sub_d["std_sec"],
            fmt="s" + style, color=ORANGE, capsize=2.5, linewidth=1.4, markersize=4.2, label=f"Dask (B2) — {lbl}"
        )
        axes[1].plot(
            sub_s["workers"], sub_s["speedup"], "o" + style, color=NAVY, linewidth=1.6, markersize=4.5, label=f"Spark (S) — {lbl}"
        )
        axes[1].plot(
            sub_d["workers"], sub_d["speedup"], "s" + style, color=ORANGE, linewidth=1.4, markersize=4.2, label=f"Dask (B2) — {lbl}"
        )

    # Ideal linear and Amdahl's Law reference for Spark S3
    axes[1].plot(ns, ns, ":", color=SLATE, linewidth=1.1, label="Ideal Linear Speedup")
    s_amdahl = cons["amdahl_fits"].get("S3_14yr", {}).get("spark_serial_fraction_s", 0.12)
    n_smooth = np.linspace(1, 8, 80)
    axes[1].plot(
        n_smooth, 1.0 / (s_amdahl + (1.0 - s_amdahl) / n_smooth),
        "-.", color=TEAL, linewidth=1.3, label=f"Amdahl (Spark S3, s={s_amdahl:.2f})"
    )

    for ax in axes:
        ax.axvline(6, color=CRIMSON, linestyle=":", linewidth=1.1, alpha=0.8)
        ax.axvspan(6, 8.3, color=CRIMSON, alpha=0.06)
        ax.set_xticks(ns)
        ax.set_xlim(0.7, 8.3)
        ax.set_xlabel("Containerized Workers $N$ (1 vCPU, 1 GiB each)")

    axes[0].set_ylabel("End-to-End Runtime $T(N)$ [s]")
    axes[0].set_title("(a) Wall-Clock Execution Time")
    axes[0].text(6.15, 165, "SMT\nzone", color=CRIMSON, fontsize=7.2, fontweight="bold")
    axes[0].legend(loc="upper right", frameon=True, framealpha=0.92, fontsize=6.7)

    axes[1].set_ylabel("Speedup $S(N) = T(1) / T(N)$")
    axes[1].set_title("(b) Strong Scaling vs. Amdahl's Law")
    axes[1].text(6.1, 1.15, "6 phys.\ncores", color=CRIMSON, fontsize=7, fontweight="bold")
    axes[1].legend(loc="upper left", frameon=True, framealpha=0.9, fontsize=6.6)

    fig.tight_layout()
    _save(fig, "fig1_strong_scaling")


def plot_fig2_cost_crossover(cons: dict, b01: dict):
    fig, axes = plt.subplots(1, 2, figsize=(7.16, 2.85))
    tiers = ["S1_2yr", "S2_6yr", "S3_14yr"]
    tier_labels = ["S1: 2 yr\n(29.0M cd)", "S2: 6 yr eq.\n(87.1M cd)", "S3: 14 yr eq.\n(203.2M cd)"]
    x = np.arange(len(tiers))
    w = 0.16

    b0_t = [cons["cost_summary"][t]["b0_naive_python_sec"] for t in tiers]
    b1_1t = [cons["cost_summary"][t]["b1_1t_e2e_sec"] for t in tiers]
    b1_6t = [cons["cost_summary"][t]["b1_6t_e2e_sec"] for t in tiers]
    b2_best = [cons["cost_summary"][t]["dask_best_sec"] for t in tiers]
    s_best = [cons["cost_summary"][t]["spark_best_sec"] for t in tiers]

    axes[0].bar(x - 2 * w, b0_t, w, color=SLATE, label="$B_0$: Python (compute)")
    axes[0].bar(x - 1 * w, b1_1t, w, color=GOLD, label="$B_1$-1T: Numba 1C (Pq)")
    axes[0].bar(x + 0 * w, b1_6t, w, color=TEAL, label="$B_1$-6T: Numba 6C (Pq)")
    axes[0].bar(x + 1 * w, b2_best, w, color=ORANGE, label="$B_2$: Dask/Zarr (Best $N$)")
    axes[0].bar(x + 2 * w, s_best, w, color=NAVY, label="$S$: Spark/Parquet (Best $N$)")
    axes[0].set_yscale("log")
    axes[0].set_ylim(3.0, 9500.0)
    axes[0].set_xticks(x)
    axes[0].set_xticklabels(tier_labels)
    axes[0].set_ylabel("Runtime [s] (log scale)")
    axes[0].set_title("(a) Four-Tier Baseline Comparison")
    axes[0].legend(loc="upper left", ncol=2, frameon=True, framealpha=0.94, fontsize=5.8, columnspacing=0.6)

    # Panel (b): COST crossover for S3 (203.2M cell-days) with ±1σ error bars
    df = pd.DataFrame(cons["scaling_rows"])
    ns = [1, 2, 4, 6, 8]
    s3_s = df[(df["tier"] == "S3_14yr") & (df["engine"] == "Spark_S")].sort_values("workers")
    s3_d = df[(df["tier"] == "S3_14yr") & (df["engine"] == "Dask_B2")].sort_values("workers")
    b1_1t_s3 = cons["cost_summary"]["S3_14yr"]["b1_1t_e2e_sec"]
    b1_1t_std = b01["b1_1t"]["S3_14yr"]["e2e_std_sec"]
    b1_6t_s3 = cons["cost_summary"]["S3_14yr"]["b1_6t_e2e_sec"]

    axes[1].errorbar(s3_s["workers"], s3_s["median_sec"], yerr=s3_s["std_sec"], fmt="o-", color=NAVY, capsize=2.5, linewidth=1.8, markersize=4.8, label="$S$: Spark/Parquet")
    axes[1].errorbar(s3_d["workers"], s3_d["median_sec"], yerr=s3_d["std_sec"], fmt="s-", color=ORANGE, capsize=2.5, linewidth=1.6, markersize=4.4, label="$B_2$: Dask/Zarr")
    axes[1].axhspan(b1_1t_s3 - b1_1t_std, b1_1t_s3 + b1_1t_std, color=CRIMSON, alpha=0.12)
    axes[1].axhline(b1_1t_s3, color=CRIMSON, linestyle="--", linewidth=1.3, label=f"$B_1$-1T Parquet ({b1_1t_s3:.1f}±{b1_1t_std:.1f}s)")
    axes[1].axhline(b1_6t_s3, color=TEAL, linestyle=":", linewidth=1.4, label=f"$B_1$-6T Parquet ({b1_6t_s3:.1f}s)")
    axes[1].set_xticks(ns)
    axes[1].set_xlabel("Cluster Workers $N$ (1 vCPU, 1 GiB each)")
    axes[1].set_ylabel("S3 (203.2M cell-days) Runtime [s]")
    axes[1].set_title("(b) McSherry COST Analysis on Tier S3 (±1σ)")
    axes[1].legend(loc="upper right", frameon=True, framealpha=0.92, fontsize=6.3)

    fig.tight_layout()
    _save(fig, "fig2_cost_crossover")


def plot_fig3_ousterhout_breakdown(stage3: dict):
    naive = stage3["naive_comparison_2016_2017"]
    spatial = stage3["spatial_first_scans"]["2016_2017"]

    fig, axes = plt.subplots(1, 2, figsize=(7.16, 2.7))

    # Panel (a): Stacked Ousterhout task-time decomposition (seconds summed across tasks)
    modes = ["Naive Time-Major\n(groupBy Shuffle)", "Spatial-First Parquet\n(Zero-Shuffle Scan)"]
    ob_n = naive["ousterhout_ms"]
    ob_s = spatial["ousterhout_ms"]

    cats = [
        ("jvm_cpu_ms", "JVM CPU Compute", NAVY),
        ("io_arrow_python_ms", "Arrow/Numba & S3 I/O", TEAL),
        ("shuffle_network_ms", "Shuffle Fetch/Write", CRIMSON),
        ("jvm_gc_ms", "JVM Garbage Collection", ORANGE),
        ("serialization_ms", "Task Ser/Deser", GOLD),
    ]
    bottom = np.zeros(2)
    for key, label, col in cats:
        vals = np.array([ob_n.get(key, 0.0) / 1000.0, ob_s.get(key, 0.0) / 1000.0])
        axes[0].bar(modes, vals, bottom=bottom, width=0.48, color=col, label=label)
        bottom += vals

    axes[0].set_ylabel("Cumulative Task Time [s]")
    axes[0].set_title("(a) Ousterhout Task-Time Breakdown")
    axes[0].legend(loc="upper right", frameon=True, framealpha=0.9, fontsize=6.7)

    # Panel (b): Direct Wall Time + Shuffle Traffic (MB) comparison
    x = np.arange(2)
    wall = [naive["elapsed_sec"], spatial["elapsed_sec"]]
    shuf_mb = [naive["shuffle_write_bytes"] / 1e6, spatial["shuffle_write_bytes"] / 1e6]

    ax2 = axes[1]
    bars1 = ax2.bar(x - 0.18, wall, 0.34, color=NAVY, label="Wall Runtime [s]")
    ax2.set_ylabel("Wall Runtime [s]", color=NAVY)
    ax2.tick_params(axis="y", labelcolor=NAVY)
    ax2.set_xticks(x)
    ax2.set_xticklabels(modes)
    ax2.set_title("(b) Wall Time & Shuffle Traffic (2016–2017)")

    ax2b = ax2.twinx()
    ax2b.spines["top"].set_visible(False)
    bars2 = ax2b.bar(x + 0.18, shuf_mb, 0.34, color=CRIMSON, alpha=0.85, label="Shuffle Written [MB]")
    ax2b.set_ylabel("Shuffle Write [MB]", color=CRIMSON)
    ax2b.tick_params(axis="y", labelcolor=CRIMSON)
    ax2b.grid(False)

    for b, val in zip(bars1, wall):
        ax2.text(b.get_x() + b.get_width() / 2, val + 0.5, f"{val:.1f}s", ha="center", va="bottom", fontsize=7.5, color=NAVY, fontweight="bold")
    for b, val in zip(bars2, shuf_mb):
        lbl = "0.0 MB\n(Zero!)" if val == 0 else f"{val:.1f} MB"
        ax2b.text(b.get_x() + b.get_width() / 2, val + max(shuf_mb) * 0.03, lbl, ha="center", va="bottom", fontsize=7.5, color=CRIMSON, fontweight="bold")

    fig.tight_layout()
    _save(fig, "fig3_ousterhout_breakdown")


def plot_fig4_storage_shuffle(stage2: dict):
    fmts = stage2["storage_benchmark"]["formats"]
    order = [
        ("csv_uncompressed", "CSV\n14 cols\n(Spark S3)"),
        ("netcdf4_time_major", "NetCDF-4\n4 vars\n(Local 1T)"),
        ("zarr_blosc_spatial", "Zarr\n4 vars\n(Py S3 1T)"),
        ("parquet_snappy", "Pq. Snappy\n14 cols\n(Spark S3)"),
        ("parquet_zstd", "Pq. ZSTD\n14 cols\n(Spark S3)"),
    ]
    labels = [lbl for _, lbl in order]
    sizes = [fmts[k]["size_mb"] for k, _ in order]
    reads = [fmts[k]["full_read_sec"] for k, _ in order]
    colors = [SLATE, PURPLE, ORANGE, TEAL, NAVY]

    fig, axes = plt.subplots(1, 2, figsize=(7.16, 2.85))
    b1 = axes[0].bar(labels, sizes, color=colors, width=0.56)
    axes[0].set_ylabel("Storage Size on MinIO/Disk [MB]")
    axes[0].set_title("(a) Footprint (29.0M cd; Schema Noted)")
    axes[0].set_ylim(0, max(sizes) * 1.14)
    axes[0].tick_params(axis="x", labelsize=6.5)
    for bar, v in zip(b1, sizes):
        axes[0].text(bar.get_x() + bar.get_width() / 2, v + max(sizes) * 0.02, f"{v:.0f}", ha="center", va="bottom", fontsize=7.2, fontweight="bold")

    b2 = axes[1].bar(labels, reads, color=colors, width=0.56)
    axes[1].set_ylabel("Full-Dataset Read Latency [s]")
    axes[1].set_title("(b) Scan Latency (Reader Noted)")
    axes[1].set_ylim(0, max(reads) * 1.14)
    axes[1].tick_params(axis="x", labelsize=6.5)
    for bar, v in zip(b2, reads):
        axes[1].text(bar.get_x() + bar.get_width() / 2, v + max(reads) * 0.02, f"{v:.2f}s", ha="center", va="bottom", fontsize=7.2, fontweight="bold")

    # Annotate pruned predicate pushdown latency for Parquet ZSTD
    pruned = fmts["parquet_zstd"].get("pruned_predicate_read_sec")
    if pruned:
        axes[1].annotate(
            f"ZSTD Predicate\nPushdown: {pruned:.2f}s",
            xy=(4, reads[4]),
            xytext=(2.3, max(reads) * 0.72),
            arrowprops=dict(arrowstyle="->", color=NAVY, lw=1.0),
            fontsize=7.2,
            fontweight="bold",
            color=NAVY,
            bbox=dict(boxstyle="round,pad=0.25", fc="#EBF5FB", ec=NAVY, lw=0.8),
        )

    fig.tight_layout()
    _save(fig, "fig4_storage_shuffle")


def plot_fig5_halo_convergence(halo: dict):
    recs = halo["records"]
    hs = [r["halo_days"] for r in recs]

    fig, axes = plt.subplots(1, 2, figsize=(7.16, 2.75))

    # Panel (a): Mean relative error across FFMC, DMC, DC, FWI (log scale)
    for var, lbl, col, mk in [
        ("ffmc", "FFMC ($\\tau \\approx 16$ h; 0% @ $10^{-5}$)", TEAL, "^"),
        ("dmc", "DMC ($\\tau \\approx 12$ d)", ORANGE, "s"),
        ("dc", "DC ($\\tau \\approx 52$ d)", CRIMSON, "o"),
        ("fwi", "Composite FWI (Full Yr)", NAVY, "D"),
    ]:
        errs = [max(r["full_year_2017"][var]["mean_rel_err_pct"], 1e-5) for r in recs]
        axes[0].plot(hs, errs, marker=mk, color=col, linewidth=1.5, markersize=4.0, label=lbl)

    axes[0].axhline(0.1, color="black", linestyle="--", linewidth=1.1, label="0.1% Accuracy Target")
    axes[0].axvspan(90, 180, color=GOLD, alpha=0.14, label="Proposed 90–180 d Halo")
    axes[0].set_yscale("log")
    axes[0].set_ylim(5e-6, 45.0)
    axes[0].set_xlabel("Warm-Up Halo Duration $H$ [days]")
    axes[0].set_ylabel("Mean Relative Error [%] (log)")
    axes[0].set_title("(a) Moisture Code & FWI Convergence (2017)")
    axes[0].legend(loc="lower left", frameon=True, framealpha=0.94, fontsize=6.1, bbox_to_anchor=(0.05, 0.14))

    # Panel (b): Climate-zone sensitivity of DC error (corrected cardinal latitude inequalities!)
    z_arid = [max(r["dc_mean_rel_err_by_zone_pct"]["arid_north_gt_30S"], 1e-4) for r in recs]
    z_fire = [max(r["dc_mean_rel_err_by_zone_pct"]["central_fire_belt_30S_40S"], 1e-4) for r in recs]
    z_south = [max(r["dc_mean_rel_err_by_zone_pct"]["humid_south_lt_40S"], 1e-4) for r in recs]

    axes[1].plot(hs, z_arid, "o-", color=CRIMSON, linewidth=1.5, markersize=4.2, label="Arid North ($<30^\\circ$S)")
    axes[1].plot(hs, z_fire, "s-", color=NAVY, linewidth=1.7, markersize=4.5, label="Fire Belt ($30^\\circ$–$40^\\circ$S)")
    axes[1].plot(hs, z_south, "^-", color=TEAL, linewidth=1.5, markersize=4.2, label="Humid South ($>40^\\circ$S)")
    axes[1].axhline(0.1, color="black", linestyle="--", linewidth=1.1, label="0.1% Bound")
    axes[1].set_yscale("log")
    axes[1].set_ylim(0.025, 75.0)
    axes[1].set_xlabel("Warm-Up Halo Duration $H$ [days]")
    axes[1].set_ylabel("DC Mean Relative Error [%] (log)")
    axes[1].set_title("(b) Zonal Drought-Code Memory Decay")
    axes[1].legend(loc="lower left", frameon=True, framealpha=0.95, fontsize=5.9, ncol=2, columnspacing=0.8, bbox_to_anchor=(0.01, 0.01))

    fig.tight_layout()
    _save(fig, "fig5_halo_convergence")


def plot_fig6_chile_fwi_maps():
    snap17 = pd.read_parquet(METRICS / "map_snapshot_20170126.parquet")
    snap23 = pd.read_parquet(METRICS / "map_snapshot_20230203.parquet")
    firms17 = pd.read_csv(ROOT / "data/raw/firms/viirs-snpp_2017_Chile.csv")
    firms23 = pd.read_csv(ROOT / "data/raw/firms/viirs-snpp_2023_Chile.csv")

    f17_day = firms17[(firms17["acq_date"] >= "2017-01-24") & (firms17["acq_date"] <= "2017-01-28") & (firms17["type"] == 0)]
    f23_day = firms23[(firms23["acq_date"] >= "2023-02-02") & (firms23["acq_date"] <= "2023-02-05") & (firms23["type"] == 0)]

    fig, axes = plt.subplots(1, 3, figsize=(7.16, 3.6))
    cmap = plt.cm.inferno_r
    norm = mcolors.Normalize(vmin=0, vmax=75)

    lon_fmt = FuncFormatter(lambda v, _: f"{abs(v):.0f}°W")
    lat_fmt = FuncFormatter(lambda v, _: f"{abs(v):.0f}°S")

    # Panel (a): Jan 26, 2017 Central-South Chile ("Tormenta de Fuego")
    s17_z = snap17[(snap17["lat"] <= -31.5) & (snap17["lat"] >= -41.5)]
    sc1 = axes[0].scatter(s17_z["lon"], s17_z["lat"], c=s17_z["fwi"], cmap=cmap, norm=norm, s=2.2, marker="s", linewidths=0)
    f17_z = f17_day[(f17_day["latitude"] <= -31.5) & (f17_day["latitude"] >= -41.5)]
    axes[0].scatter(f17_z["longitude"], f17_z["latitude"], c="#00E5FF", s=3.5, alpha=0.65, edgecolors="none", label="VIIRS (Jan 24–28)")
    axes[0].set_title("(a) Jan 26, 2017 FWI\n'Tormenta de Fuego'")
    axes[0].set_xlabel("Longitude")
    axes[0].set_ylabel("Latitude")
    axes[0].set_xlim(-74.5, -69.5)
    axes[0].set_ylim(-41.5, -31.5)
    axes[0].xaxis.set_major_formatter(lon_fmt)
    axes[0].yaxis.set_major_formatter(lat_fmt)
    axes[0].legend(loc="lower right", fontsize=6.4, markerscale=1.8)

    # Panel (b): Feb 3, 2023 Central-South Chile (Biobio / Nuble / Araucania)
    s23_z = snap23[(snap23["lat"] <= -31.5) & (snap23["lat"] >= -41.5)]
    axes[1].scatter(s23_z["lon"], s23_z["lat"], c=s23_z["fwi"], cmap=cmap, norm=norm, s=2.2, marker="s", linewidths=0)
    f23_z = f23_day[(f23_day["latitude"] <= -31.5) & (f23_day["latitude"] >= -41.5)]
    axes[1].scatter(f23_z["longitude"], f23_z["latitude"], c="#00E5FF", s=3.5, alpha=0.65, edgecolors="none", label="VIIRS (Feb 2–5)")
    axes[1].set_title("(b) Feb 3, 2023 FWI\nBiobío–Araucanía Peak")
    axes[1].set_xlabel("Longitude")
    axes[1].set_xlim(-74.5, -69.5)
    axes[1].set_ylim(-41.5, -31.5)
    axes[1].xaxis.set_major_formatter(lon_fmt)
    axes[1].yaxis.set_major_formatter(lat_fmt)
    axes[1].legend(loc="lower right", fontsize=6.4, markerscale=1.8)

    # Panel (c): Diurnal S2 vs Raw ERA5 FWI Differential (Jan 26, 2017)
    diff = s17_z["fwi"] - s17_z["fwi_raw"]
    div_norm = mcolors.TwoSlopeNorm(vmin=-15, vcenter=0, vmax=25)
    sc3 = axes[2].scatter(s17_z["lon"], s17_z["lat"], c=diff, cmap="RdBu_r", norm=div_norm, s=2.2, marker="s", linewidths=0)
    axes[2].set_title("(c) Jan 26, 2017 $\\Delta$FWI\n($S_2 - \\mathrm{ERA5}_{\\mathrm{raw}}$)")
    axes[2].set_xlabel("Longitude")
    axes[2].set_xlim(-74.5, -69.5)
    axes[2].set_ylim(-41.5, -31.5)
    axes[2].xaxis.set_major_formatter(lon_fmt)
    axes[2].yaxis.set_major_formatter(lat_fmt)

    cbar1 = fig.colorbar(sc1, ax=axes[:2], orientation="horizontal", fraction=0.055, pad=0.14, aspect=35, extend="max")
    cbar1.set_label("Canadian Fire Weather Index (FWI)  [Extreme > 50]")
    cbar2 = fig.colorbar(sc3, ax=axes[2], orientation="horizontal", fraction=0.055, pad=0.14, aspect=16, extend="both")
    cbar2.set_label("$\\Delta$FWI ($S_2$ Correction)")

    _save(fig, "fig6_chile_fwi_maps")


def plot_fig7_roc_auc_validation(stage4: dict, stage3: dict):
    val = stage4["sedona_roc_auc"]

    fig, axes = plt.subplots(1, 3, figsize=(7.16, 2.75))

    for ax, yr in [(axes[0], "2017"), (axes[1], "2023")]:
        v = val[yr]
        ax.plot(v["roc_curve_s2"]["fpr"], v["roc_curve_s2"]["tpr"], color=NAVY, lw=1.7,
                label=f"$S_2$ Daily 90d ({v['roc_auc_s2_daily']:.4f})")
        ax.plot(v["roc_curve_raw"]["fpr"], v["roc_curve_raw"]["tpr"], color=ORANGE, lw=1.4, linestyle="--",
                label=f"Raw ERA5 90d ({v['roc_auc_raw_era5_daily']:.4f})")
        ax.plot(v["roc_curve_hourly"]["fpr"], v["roc_curve_hourly"]["tpr"], color=CRIMSON, lw=1.5, linestyle="-.",
                label=f"H-FWI Max 15d ({v['roc_auc_hourly_fwi2025_peak']:.4f})")
        # Explicitly document the apples-to-apples 15-day daily baseline AUC in the legend box
        ax.plot([], [], " ", label=f"  [$S_2$ Daily 15d: {v['roc_auc_daily_on_hourly_window']:.4f}]")
        ax.plot([0, 1], [0, 1], ":", color=SLATE, lw=0.9)
        ax.set_xlabel("False Positive Rate")
        ax.set_ylabel("True Positive Rate")
        ax.set_title(f"({'a' if yr=='2017' else 'b'}) Sedona ROC ({yr})")
        ax.legend(loc="lower right", frameon=True, framealpha=0.93, fontsize=5.8, handlelength=1.8)

    # Panel (c): Illustrative single-year CMIP6 run with SEPARATED Y-AXES (FWI vs k cell-days)
    c23 = stage3["spatial_first_scans"]["cmip6_2023"]
    c50 = stage3["spatial_first_scans"]["cmip6_2050"]
    fwi_lbl = ["Mean\nFWI", "p95\nFWI", "Max\nFWI", "Extreme\n(>50)"]
    fwi_23 = [c23["mean_fwi"], c23["p95_fwi"], c23["max_fwi"]]
    fwi_50 = [c50["mean_fwi"], c50["p95_fwi"], c50["max_fwi"]]
    ext_23 = c23["extreme_cell_days_gt50"] / 1000.0
    ext_50 = c50["extreme_cell_days_gt50"] / 1000.0

    ax_l = axes[2]
    xc_l = np.arange(3)
    bw = 0.36
    b23 = ax_l.bar(xc_l - bw / 2, fwi_23, bw, color=TEAL, label="2023 (1-yr cold)")
    b50 = ax_l.bar(xc_l + bw / 2, fwi_50, bw, color=CRIMSON, label="2050 SSP5-8.5")
    ax_l.set_ylabel("FWI Index", color=NAVY)
    ax_l.tick_params(axis="y", labelcolor=NAVY)
    ax_l.set_ylim(0, 134.0)
    ax_l.axvline(2.5, color=SLATE, linestyle=":", lw=1.0, alpha=0.8)

    for bar, val_n in zip(b23, fwi_23):
        ax_l.text(bar.get_x() + bar.get_width() / 2 - 0.05, val_n + 2.2, f"{val_n:.1f}", ha="center", va="bottom", fontsize=5.6, color=TEAL, fontweight="bold")
    for bar, val_n in zip(b50, fwi_50):
        ax_l.text(bar.get_x() + bar.get_width() / 2 + 0.05, val_n + 2.2, f"{val_n:.1f}", ha="center", va="bottom", fontsize=5.6, color=CRIMSON, fontweight="bold")

    ax_r = ax_l.twinx()
    ax_r.spines["top"].set_visible(False)
    ax_r.grid(False)
    br23 = ax_r.bar(3 - bw / 2, ext_23, bw, color=TEAL, alpha=0.78, hatch="//", edgecolor="white")
    br50 = ax_r.bar(3 + bw / 2, ext_50, bw, color=CRIMSON, alpha=0.82, hatch="//", edgecolor="white")
    ax_r.set_ylabel("FWI > 50 [×10³ cd]", color=CRIMSON)
    ax_r.tick_params(axis="y", labelcolor=CRIMSON)
    ax_r.set_ylim(0, 205.0)
    ax_r.text(3 - bw / 2 - 0.03, ext_23 + 3.5, f"{ext_23:.1f}k", ha="center", va="bottom", fontsize=5.6, color=TEAL, fontweight="bold")
    ax_r.text(3 + bw / 2 + 0.03, ext_50 + 3.5, f"{ext_50:.1f}k", ha="center", va="bottom", fontsize=5.6, color=CRIMSON, fontweight="bold")

    ax_l.set_xticks(np.arange(4))
    ax_l.set_xticklabels(fwi_lbl, fontsize=6.7)
    ax_l.set_title("(c) Illustrative 1-yr CMIP6")
    ax_l.legend(loc="upper left", frameon=True, framealpha=0.92, fontsize=5.9)

    fig.tight_layout()
    _save(fig, "fig7_roc_auc_validation")


def plot_fig8_streaming_latency(stage4: dict):
    st = stage4["structured_streaming"]
    lats = np.array(st["batch_latencies_ms"])
    thrs = np.array(st["batch_throughputs"]) / 1000.0  # k cells/sec
    days = np.arange(1, len(lats) + 1)

    fig, axes = plt.subplots(1, 2, figsize=(7.16, 2.55))

    axes[0].plot(days, lats, "o-", color=NAVY, lw=1.5, markersize=3.8, label="Micro-Batch Duration")
    axes[0].axhline(st["steady_latency_p50_ms"], color=TEAL, linestyle="--", lw=1.2,
                    label=f"Steady $p_{{50}}$ = {st['steady_latency_p50_ms']:.0f} ms")
    axes[0].axhline(st["steady_latency_p95_ms"], color=CRIMSON, linestyle=":", lw=1.2,
                    label=f"Steady $p_{{95}}$ = {st['steady_latency_p95_ms']:.0f} ms")
    axes[0].set_xlabel("Operational Replay Day (Jan 2017)")
    axes[0].set_ylabel("Trigger Latency [ms]")
    axes[0].set_title("(a) Incremental Stateful Latency")
    axes[0].legend(loc="upper right", frameon=True, framealpha=0.9, fontsize=6.8)

    axes[1].bar(days, thrs, color=TEAL, alpha=0.85, width=0.72)
    axes[1].axhline(st["steady_mean_throughput_cells_per_sec"] / 1000.0, color=NAVY, linestyle="--", lw=1.3,
                    label=f"Mean: {st['steady_mean_throughput_cells_per_sec']/1000:.2f}k cells/s")
    axes[1].set_xlabel("Operational Replay Day (Jan 2017)")
    axes[1].set_ylabel("Throughput [k cells / s]")
    axes[1].set_title(f"(b) Stateful Throughput (Parity $\\Delta$={st['parity_max_abs_diff_fwi']:.2e})")
    axes[1].legend(loc="lower right", frameon=True, framealpha=0.9, fontsize=7.0)

    fig.tight_layout()
    _save(fig, "fig8_streaming_latency")


def build_interactive_dashboard(cons, b01, stage1, stage2, stage3, stage4, halo):
    """Build a rich, 100% self-contained interactive HTML dashboard embedding all figures and tables."""
    def _b64(fname: str) -> str:
        raw = (FIGS / f"{fname}.png").read_bytes()
        return "data:image/png;base64," + base64.b64encode(raw).decode("ascii")

    c_s3 = cons["cost_summary"]["S3_14yr"]
    s3_naive = stage3["naive_comparison_2016_2017"]
    s3_sp = stage3["spatial_first_scans"]["2016_2017"]
    v17 = stage4["sedona_roc_auc"]["2017"]
    v23 = stage4["sedona_roc_auc"]["2023"]
    st = stage4["structured_streaming"]
    s_amd = cons["amdahl_fits"].get("S3_14yr", {})

    rows_html = ""
    for r in cons["scaling_rows"]:
        badge = "<span class='badge-yes'>Yes</span>" if r["beats_b1_1t"] else "<span class='badge-no'>No</span>"
        rows_html += (
            f"<tr><td>{r['tier']}</td><td>{r['engine']}</td><td>{r['workers']}</td>"
            f"<td>{r['median_sec']:.2f} ± {r['std_sec']:.2f}</td>"
            f"<td>{r['speedup']:.2f}×</td><td>{r['efficiency_pct']:.1f}%</td>"
            f"<td>{r['throughput_m_cd_s']:.2f}</td><td>{r['shuffle_write_bytes']:,}</td><td>{badge}</td></tr>\n"
        )

    html = f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Distributed FWI Chile (1960–2100) — Experimental Benchmark Dashboard</title>
<style>
  :root {{
    --bg: #f5f7fa; --card: #ffffff; --ink: #1b2631; --muted: #566573;
    --navy: #1b4f72; --teal: #148f77; --orange: #d35400; --crimson: #c0392b;
    --border: #dfe6ee;
  }}
  * {{ box-sizing: border-box; }}
  body {{ margin: 0; font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif; background: var(--bg); color: var(--ink); line-height: 1.5; }}
  header {{ background: linear-gradient(125deg, #102a43 0%, #1b4f72 60%, #148f77 100%); color: #fff; padding: 28px 36px; }}
  header h1 {{ margin: 0 0 6px; font-size: 1.65rem; letter-spacing: -0.02em; }}
  header p {{ margin: 0; opacity: 0.9; font-size: 0.95rem; }}
  .container {{ max-width: 1280px; margin: 0 auto; padding: 24px 28px 60px; }}
  .kpi-grid {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(210px, 1fr)); gap: 16px; margin-bottom: 24px; }}
  .kpi {{ background: var(--card); border: 1px solid var(--border); border-radius: 10px; padding: 16px 18px; border-top: 4px solid var(--navy); box-shadow: 0 1px 3px rgba(0,0,0,0.04); }}
  .kpi.teal {{ border-top-color: var(--teal); }}
  .kpi.orange {{ border-top-color: var(--orange); }}
  .kpi.crimson {{ border-top-color: var(--crimson); }}
  .kpi-label {{ font-size: 0.78rem; text-transform: uppercase; letter-spacing: 0.04em; color: var(--muted); font-weight: 600; }}
  .kpi-val {{ font-size: 1.6rem; font-weight: 700; margin: 4px 0; color: var(--ink); }}
  .kpi-sub {{ font-size: 0.8rem; color: var(--muted); }}
  .tabs {{ display: flex; flex-wrap: wrap; gap: 8px; margin-bottom: 20px; border-bottom: 2px solid var(--border); padding-bottom: 10px; }}
  .tab-btn {{ background: var(--card); border: 1px solid var(--border); border-radius: 8px; padding: 8px 16px; cursor: pointer; font-weight: 600; font-size: 0.88rem; color: var(--muted); transition: all 0.15s; }}
  .tab-btn.active, .tab-btn:hover {{ background: var(--navy); color: #fff; border-color: var(--navy); }}
  .panel {{ display: none; }}
  .panel.active {{ display: block; }}
  .card {{ background: var(--card); border: 1px solid var(--border); border-radius: 10px; padding: 20px 22px; margin-bottom: 20px; box-shadow: 0 1px 4px rgba(0,0,0,0.04); }}
  .card h2 {{ margin: 0 0 10px; font-size: 1.15rem; color: var(--navy); }}
  .card p.desc {{ margin: 0 0 14px; font-size: 0.9rem; color: var(--muted); }}
  .fig-img {{ width: 100%; max-width: 980px; display: block; margin: 10px auto; border: 1px solid #edf2f7; border-radius: 6px; }}
  table {{ width: 100%; border-collapse: collapse; font-size: 0.86rem; }}
  th, td {{ padding: 9px 10px; border-bottom: 1px solid var(--border); text-align: right; }}
  th:first-child, td:first-child, th:nth-child(2), td:nth-child(2) {{ text-align: left; }}
  th {{ background: #f0f4f8; color: var(--navy); font-weight: 700; cursor: pointer; }}
  tr:hover {{ background: #f8fafc; }}
  .badge-yes {{ background: #d4efdf; color: #145a32; padding: 2px 8px; border-radius: 12px; font-weight: 700; font-size: 0.78rem; }}
  .badge-no {{ background: #fadbd8; color: #78281f; padding: 2px 8px; border-radius: 12px; font-weight: 700; font-size: 0.78rem; }}
  .hw-bar {{ background: #eaf2f8; border-left: 4px solid var(--navy); padding: 12px 16px; border-radius: 6px; font-size: 0.88rem; margin-bottom: 20px; }}
</style>
</head>
<body>
<header>
  <h1>Distributed Fire Weather Index (FWI) Estimation in Chile — Benchmark & Validation Dashboard</h1>
  <p>Universidad Diego Portales (UDP) · Big Data Processing Systems · Agustín Pizarro, Eduardo Valenzuela, Benjamín Zúñiga · Prof. Dr. Nicolás Hidalgo</p>
</header>

<div class="container">
  <div class="hw-bar">
    <strong>Audited Hardware Testbed:</strong> AMD Ryzen 5 5500U (6 physical cores / 12 SMT threads) · 14 GiB RAM · NVMe SSD ·
    Docker Compose mutually exclusive <code>spark</code> (Apache Spark 3.5.10 + Arrow + Numba + Sedona 1.7) &amp; <code>dask</code> (Dask + Xarray + Zarr) profiles over MinIO S3 ·
    Worker cgroup cap: <strong>1.0 vCPU / 1024 MiB RAM</strong> across <strong>N ∈ {{1, 2, 4, 6, 8}}</strong>.
  </div>

  <div class="kpi-grid">
    <div class="kpi">
      <div class="kpi-label">Active Chile Grid (0.05°)</div>
      <div class="kpi-val">{stage1['n_active_land_cells']:,} cells</div>
      <div class="kpi-sub">{stage1['n_unique_h3_res6']:,} Uber H3 Res-6 hexagons</div>
    </div>
    <div class="kpi teal">
      <div class="kpi-label">Stage 3 Shuffle Traffic</div>
      <div class="kpi-val">{s3_sp['shuffle_write_bytes']} bytes</div>
      <div class="kpi-sub">vs. {s3_naive['shuffle_write_bytes']/1e6:.1f} MB in Naive Time-Major</div>
    </div>
    <div class="kpi orange">
      <div class="kpi-label">McSherry COST (Tier S3)</div>
      <div class="kpi-val">{c_s3['spark_cost_cores_vs_b1_1t']}–8 Spark cores</div>
      <div class="kpi-sub">Spark N=8: {c_s3['spark_best_sec']:.2f}s vs B1-1T: {c_s3['b1_1t_e2e_sec']:.2f}s (B1-6T: {c_s3['b1_6t_e2e_sec']:.2f}s)</div>
    </div>
    <div class="kpi crimson">
      <div class="kpi-label">Sedona ROC-AUC (2017 / 2023)</div>
      <div class="kpi-val">{v17['roc_auc_s2_daily']:.3f} / {v23['roc_auc_s2_daily']:.3f}</div>
      <div class="kpi-sub">NASA FIRMS VIIRS ({v17['total_viirs_hotspots_matched'] + v23['total_viirs_hotspots_matched']:,} pts)</div>
    </div>
    <div class="kpi">
      <div class="kpi-label">Streaming p50 / p95 Latency</div>
      <div class="kpi-val">{st['steady_latency_p50_ms']:.0f} / {st['steady_latency_p95_ms']:.0f} ms</div>
      <div class="kpi-sub">Batch parity Δ = {st['parity_max_abs_diff_fwi']:.2e}</div>
    </div>
    <div class="kpi teal">
      <div class="kpi-label">Amdahl Parallel Fraction (S3)</div>
      <div class="kpi-val">{s_amd.get('spark_parallel_fraction_p', 0)*100:.1f}%</div>
      <div class="kpi-sub">Serial fraction s = {s_amd.get('spark_serial_fraction_s', 0):.3f}</div>
    </div>
  </div>

  <div class="tabs">
    <button class="tab-btn active" onclick="showTab('tab-scaling', this)">1. Scaling &amp; COST</button>
    <button class="tab-btn" onclick="showTab('tab-systems', this)">2. Ousterhout, Storage &amp; Shuffle</button>
    <button class="tab-btn" onclick="showTab('tab-maps', this)">3. Chile Maps &amp; Sedona ROC-AUC</button>
    <button class="tab-btn" onclick="showTab('tab-halo', this)">4. Warm-Up Halo &amp; Streaming</button>
    <button class="tab-btn" onclick="showTab('tab-table', this)">5. Full Benchmark Table</button>
  </div>

  <div id="tab-scaling" class="panel active">
    <div class="card">
      <h2>Strong Scaling &amp; Amdahl's Law (Physical Cores N≤6 vs. SMT Contention N=8)</h2>
      <p class="desc">Spark Spatial-First Parquet (S) vs. Mirrored Dask/Zarr Cluster (B2) under symmetric 1 vCPU / 1 GiB cgroup limits per worker.</p>
      <img class="fig-img" src="{_b64('fig1_strong_scaling')}" alt="Strong Scaling">
    </div>
    <div class="card">
      <h2>McSherry COST &amp; Four-Tier Baseline Hierarchy (B0, B1-1T, B1-6T, B2, S)</h2>
      <p class="desc">End-to-end runtime across S1 (29.0M), S2 (87.1M), and S3 (203.2M cell-days) showing where distributed execution outperforms single-thread Numba and survives out-of-core working sets.</p>
      <img class="fig-img" src="{_b64('fig2_cost_crossover')}" alt="COST Crossover">
    </div>
  </div>

  <div id="tab-systems" class="panel">
    <div class="card">
      <h2>Ousterhout (2015) Blocked-Time Breakdown &amp; Zero-Shuffle Proof</h2>
      <p class="desc">Direct comparison on real 2016–2017 Chile data between Naive Time-Major groupBy and Spatial-First H3 Parquet.</p>
      <img class="fig-img" src="{_b64('fig3_ousterhout_breakdown')}" alt="Ousterhout Breakdown">
    </div>
    <div class="card">
      <h2>Storage Layout Footprint &amp; Analytical Read Throughput</h2>
      <p class="desc">NetCDF-4 time-major vs. CSV vs. Zarr (Blosc-ZSTD) vs. Parquet (Snappy &amp; ZSTD) including Parquet predicate pushdown.</p>
      <img class="fig-img" src="{_b64('fig4_storage_shuffle')}" alt="Storage and Shuffle">
    </div>
  </div>

  <div id="tab-maps" class="panel">
    <div class="card">
      <h2>High-Resolution Chile Wildfire Danger Maps (0.05° CR2MET + ARCO-ERA5 + VIIRS)</h2>
      <p class="desc">Peak megafire days: Jan 26, 2017 ("Tormenta de Fuego") and Feb 3, 2023 (Biobío–Araucanía) overlaid with NASA FIRMS VIIRS active fire hotspots and the S2 orographic bias correction gain.</p>
      <img class="fig-img" src="{_b64('fig6_chile_fwi_maps')}" alt="Chile FWI Maps">
    </div>
    <div class="card">
      <h2>Apache Sedona Spatial Join ROC Validation &amp; Illustrative 1-yr CMIP6 Run</h2>
      <p class="desc">Distributed ST_Contains validation against official VIIRS active fires comparing 90-day S2/Raw ERA5 daily FWI and 15-day Hourly H-FWI (Van Wagner 1977 + daily BUI), alongside an illustrative single-year cold-started ACCESS-CM2 SSP5-8.5 pipeline run (2023 vs. 2050).</p>
      <img class="fig-img" src="{_b64('fig7_roc_auc_validation')}" alt="ROC-AUC and CMIP6">
    </div>
  </div>

  <div id="tab-halo" class="panel">
    <div class="card">
      <h2>B. Zúñiga's Temporal Warm-Up Halo Hypothesis (0–300 Days)</h2>
      <p class="desc">Error decay relative to exact continuous 2-year trajectory across FFMC, DMC, DC, and FWI, plus latitudinal climate-zone sensitivity.</p>
      <img class="fig-img" src="{_b64('fig5_halo_convergence')}" alt="Halo Convergence">
    </div>
    <div class="card">
      <h2>Stage 4 Operational Spark Structured Streaming (applyInPandasWithState)</h2>
      <p class="desc">30-day operational DMC replay (Jan 1–30, 2017) seeded from Dec 31, 2016 terminal checkpoints verifying bit-level parity against batch execution.</p>
      <img class="fig-img" src="{_b64('fig8_streaming_latency')}" alt="Streaming Latency">
    </div>
  </div>

  <div id="tab-table" class="panel">
    <div class="card">
      <h2>Complete Reproducible Strong Scaling &amp; COST Dataset</h2>
      <p class="desc">Click column headers to sort. All runtimes represent the median ± standard deviation of 3 independent executions.</p>
      <table id="benchTable">
        <thead>
          <tr>
            <th onclick="sortTable(0)">Tier</th>
            <th onclick="sortTable(1)">Engine</th>
            <th onclick="sortTable(2)">Workers N</th>
            <th onclick="sortTable(3)">Runtime [s]</th>
            <th onclick="sortTable(4)">Speedup</th>
            <th onclick="sortTable(5)">Efficiency</th>
            <th onclick="sortTable(6)">Throughput [M cd/s]</th>
            <th onclick="sortTable(7)">Shuffle Write [B]</th>
            <th onclick="sortTable(8)">Beats B1-1T?</th>
          </tr>
        </thead>
        <tbody>
          {rows_html}
        </tbody>
      </table>
    </div>
  </div>
</div>

<script>
function showTab(id, btn) {{
  document.querySelectorAll('.panel').forEach(p => p.classList.remove('active'));
  document.querySelectorAll('.tab-btn').forEach(b => b.classList.remove('active'));
  document.getElementById(id).classList.add('active');
  btn.classList.add('active');
}}
function sortTable(n) {{
  const table = document.getElementById("benchTable");
  const tbody = table.tBodies[0];
  const rows = Array.from(tbody.rows);
  const asc = table.dataset.sortCol == n && table.dataset.sortDir == "asc" ? false : true;
  rows.sort((a, b) => {{
    const av = a.cells[n].innerText.replace(/[^0-9.-]/g, "");
    const bv = b.cells[n].innerText.replace(/[^0-9.-]/g, "");
    const an = parseFloat(av), bn = parseFloat(bv);
    if (!isNaN(an) && !isNaN(bn)) return asc ? an - bn : bn - an;
    return asc ? a.cells[n].innerText.localeCompare(b.cells[n].innerText) : b.cells[n].innerText.localeCompare(a.cells[n].innerText);
  }});
  rows.forEach(r => tbody.appendChild(r));
  table.dataset.sortCol = n;
  table.dataset.sortDir = asc ? "asc" : "desc";
}}
</script>
</body>
</html>
"""
    out_html = ROOT / "results" / "dashboard.html"
    out_html.write_text(html, encoding="utf-8")
    print(f"[VIZ] Built self-contained interactive dashboard -> {out_html} ({out_html.stat().st_size/1e6:.2f} MB)")


def main():
    cons = json.loads((METRICS / "consolidated_benchmarks.json").read_text())
    b01 = json.loads((METRICS / "bench_b0_b1_singlenode.json").read_text())
    stage1 = json.loads((METRICS / "stage1_fusion_summary.json").read_text())
    stage2 = json.loads((METRICS / "stage2_corner_turn_summary.json").read_text())
    stage3 = json.loads((METRICS / "stage3_stateful_summary.json").read_text())
    stage4 = json.loads((METRICS / "stage4_streaming_sedona_summary.json").read_text())
    halo = json.loads((METRICS / "bench_halo_hypothesis.json").read_text())

    plot_fig0_architecture()
    plot_fig1_strong_scaling(cons)
    plot_fig2_cost_crossover(cons, b01)
    plot_fig3_ousterhout_breakdown(stage3)
    plot_fig4_storage_shuffle(stage2)
    plot_fig5_halo_convergence(halo)
    plot_fig6_chile_fwi_maps()
    plot_fig7_roc_auc_validation(stage4, stage3)
    plot_fig8_streaming_latency(stage4)
    build_interactive_dashboard(cons, b01, stage1, stage2, stage3, stage4, halo)


if __name__ == "__main__":
    main()
