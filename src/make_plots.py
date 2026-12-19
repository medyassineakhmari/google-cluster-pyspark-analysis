import os
import re
import numpy as np
import pandas as pd
import matplotlib.pyplot as plt

os.makedirs("figures", exist_ok=True)

plt.rcParams.update({
    "figure.facecolor": "white",
    "axes.facecolor": "white",
    "axes.edgecolor": "#CBD5E1",
    "axes.spines.top": False,
    "axes.spines.right": False,
    "axes.grid": True,
    "grid.color": "#E2E8F0",
    "grid.linewidth": 0.8,
    "axes.axisbelow": True,
    "font.family": "DejaVu Sans",
    "font.size": 10,
    "axes.titlesize": 11.5,
    "axes.titleweight": "bold",
    "axes.labelsize": 10,
    "legend.frameon": False,
})

NAVY, TEAL, CORAL, AMBER, SLATE, INDIGO = (
    "#1E3A5F", "#0D9488", "#E05A47", "#D97706", "#64748B", "#4F46E5"
)

def exists(*paths):
    return all(os.path.exists(p) for p in paths)

def clean_label(s):
    return re.sub(r"^\d+\)\s*", "", str(s))

def save(fig, name, title, subtitle=None):
    fig_h = fig.get_figheight()
    title_y = 1.0 - 0.14 / fig_h
    fig.suptitle(title, fontsize=13.5, fontweight="bold", x=0.04, ha="left", y=title_y, va="top")
    if subtitle:
        sub_y = 1.0 - 0.44 / fig_h
        fig.text(0.04, sub_y, subtitle, fontsize=9.5, color=SLATE, ha="left", va="top")
        top_rect = 1.0 - 0.82 / fig_h
    else:
        top_rect = 1.0 - 0.56 / fig_h
    fig.tight_layout(rect=[0.01, 0.01, 0.99, top_rect])
    path = f"figures/{name}"
    fig.savefig(path, dpi=200, bbox_inches="tight")
    plt.close(fig)
    print(f"Saved {path}")

# Fig 1: Hardware composition and maintenance by CPU class
if exists("results/q1_machines.csv", "results/q3_maint_class.csv"):
    q1_raw = pd.read_csv("results/q1_machines.csv")
    q1 = (
        q1_raw.groupby(["cpus", "memory"], as_index=False)["count"].sum()
        .sort_values("count", ascending=False)
    )
    tot_m = q1["count"].sum()
    q1 = q1.head(6).copy()
    q1["pct"] = q1["count"] * 100.0 / tot_m
    q1["label"] = q1.apply(lambda r: f"{r['cpus']:.2f} CPU / {r['memory']:.2f} RAM", axis=1)
    q1 = q1.iloc[::-1]

    q3 = pd.read_csv("results/q3_maint_class.csv").fillna(0).sort_values("cpus")
    max_idx = q3["pct_machines_affected"].idxmax()

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11.8, 4.6))
    bar_colors = [NAVY if i == len(q1) - 1 else "#94A3B8" for i in range(len(q1))]
    bars = ax1.barh(q1["label"], q1["pct"], color=bar_colors)
    for b, n in zip(bars, q1["count"]):
        ax1.text(b.get_width() + 1.0, b.get_y() + b.get_height() / 2,
                 f"{b.get_width():.1f}% ({int(n):,})", va="center", fontsize=8.5)
    ax1.set_xlim(0, q1["pct"].max() * 1.28)
    ax1.set_xlabel("Share of fleet (%)")
    ax1.set_title("Hardware configurations (top 6)")
    ax1.grid(axis="y", visible=False)

    labels = [f"{c:.2f} CPU\n(n={int(n):,})" for c, n in zip(q3["cpus"], q3["total_machines"])]
    c3_colors = [CORAL if idx == max_idx else TEAL for idx in q3.index]
    bars2 = ax2.bar(labels, q3["pct_machines_affected"], color=c3_colors, width=0.55)
    y_top = max(q3["pct_machines_affected"].max() * 1.30, 10)
    for b, d in zip(bars2, q3["avg_downtime_hours"]):
        ax2.text(b.get_x() + b.get_width() / 2, b.get_height() + y_top * 0.025,
                 f"{b.get_height():.1f}%\n(avg. {d:.1f} h)", ha="center", va="bottom", fontsize=8.5)
    ax2.set_ylim(0, y_top)
    ax2.set_ylabel("Machines with >= 1 maintenance (%)")
    ax2.set_title("Maintenance impact by CPU class")
    ax2.grid(axis="x", visible=False)
    save(fig, "fig01_machines_maintenance.png",
         "Cluster hardware and maintenance",
         "Hardware breakdown and maintenance frequency with average downtime per CPU class")

# Fig 2: Scheduling class distribution and eviction probability
if exists("results/q4_sched_class.csv", "results/q6_evict_class.csv"):
    q4 = pd.read_csv("results/q4_sched_class.csv").sort_values("scheduling_class")
    q6 = pd.read_csv("results/q6_evict_class.csv").sort_values("scheduling_class")
    x = np.arange(len(q4))
    w = 0.36

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11.4, 4.5))
    ax1.bar(x - w / 2, q4["job_pct"], width=w, color=NAVY, label="Jobs")
    ax1.bar(x + w / 2, q4["task_pct"], width=w, color=TEAL, label="Tasks")
    ax1.set_xticks(x, [f"Class {int(c)}" for c in q4["scheduling_class"]])
    ax1.set_ylabel("Share of total (%)")
    ax1.set_title("Distribution of jobs vs tasks")
    ax1.legend()
    ax1.grid(axis="x", visible=False)

    max_ev_idx = q6["evict_prob_pct"].idxmax()
    c6_colors = [CORAL if idx == max_ev_idx else TEAL for idx in q6.index]
    bars = ax2.bar([f"Class {int(c)}" for c in q6["scheduling_class"]],
                   q6["evict_prob_pct"], color=c6_colors, width=0.55)
    y_top = max(q6["evict_prob_pct"].max() * 1.30, 10)
    for b, prio in zip(bars, q6["avg_priority"]):
        ax2.text(b.get_x() + b.get_width() / 2, b.get_height() + y_top * 0.025,
                 f"{b.get_height():.1f}%\n(prio {prio:.1f})", ha="center", va="bottom", fontsize=8.5)
    ax2.set_ylim(0, y_top)
    ax2.set_ylabel("Tasks evicted at least once (%)")
    ax2.set_title("Eviction probability by class")
    ax2.grid(axis="x", visible=False)
    save(fig, "fig02_sched_class_evictions.png",
         "Scheduling classes and evictions",
         "Volume of jobs and tasks by class compared with task eviction rates")

# Fig 3: Requested vs actual resource usage
if exists("results/q8_sample.csv", "results/q8_summary.csv"):
    q8 = pd.read_csv("results/q8_sample.csv")
    q8s = pd.read_csv("results/q8_summary.csv").iloc[0]
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11.8, 4.9))
    panels = [
        (ax1, "cpu_req", "avg_cpu_used", "CPU requested vs avg used", q8s["corr_cpu_avg"]),
        (ax2, "mem_req", "avg_mem_used", "Memory requested vs avg used", q8s["corr_mem_avg"]),
    ]
    for ax, col_x, col_y, title, r_val in panels:
        sub = q8[(q8[col_x] > 0) & (q8[col_y] > 0)]
        hb = ax.hexbin(sub[col_x], sub[col_y], gridsize=42, bins="log", cmap="GnBu",
                       xscale="log", yscale="log", mincnt=1)
        lo = min(sub[col_x].min(), sub[col_y].min())
        hi = max(sub[col_x].max(), sub[col_y].max())
        ax.plot([lo, hi], [lo, hi], ls="--", color=CORAL, lw=1.4, label="Usage = Request (y = x)")
        ax.text(0.05, 0.90, f"Pearson r = {r_val:.4f}", transform=ax.transAxes,
                bbox=dict(boxstyle="round,pad=0.3", fc="white", ec="#CBD5E1"), fontsize=9)
        ax.set_title(title)
        ax.set_xlabel("Requested resource")
        ax.set_ylabel("Actual resource used")
        ax.legend(loc="lower right", fontsize=8.5)
        fig.colorbar(hb, ax=ax, label="Tasks (log10)")
    save(fig, "fig03_req_vs_usage.png",
         "Over-provisioning: requests vs actual usage",
         f"Sample of {len(q8):,} tasks; correlations computed on {int(q8s['n_tasks']):,} matched tasks")

# Fig 4: Eviction frequency by machine load
if exists("results/q9_cpu_buckets.csv", "results/q9_mem_buckets.csv"):
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12.0, 4.7))
    for ax, path, label, col in [
        (ax1, "results/q9_cpu_buckets.csv", "Machine CPU utilization", AMBER),
        (ax2, "results/q9_mem_buckets.csv", "Machine memory utilization", INDIGO),
    ]:
        df = pd.read_csv(path).sort_values("util_bucket")
        tick_lbls = [f"{clean_label(b)}\n(n={int(n):,})" for b, n in zip(df["util_bucket"], df["n_bins"])]
        bars = ax.bar(tick_lbls, df["pct_bins_evict"], color=col, width=0.58)
        top = max(df["pct_bins_evict"].max(), 0.5) * 1.32
        for b, ev in zip(bars, df["avg_evicts"]):
            ax.text(b.get_x() + b.get_width() / 2, b.get_height() + top * 0.025,
                    f"{b.get_height():.2f}%\n({ev:.3f})", ha="center", va="bottom", fontsize=7.8)
        ax.set_ylim(0, top)
        ax.set_xlabel(label)
        ax.set_ylabel("5-min bins with >= 1 eviction (%)")
        plt.setp(ax.get_xticklabels(), rotation=18, ha="right", fontsize=8.2)
        ax.set_title(f"{label} vs evictions")
        ax.grid(axis="x", visible=False)
    save(fig, "fig04_load_vs_evictions.png",
         "Eviction frequency by machine load",
         "Share of 5-minute (machine, bin) intervals with >= 1 eviction (mean count in parentheses)")

# Fig 5: Resource over-commitment distributions
if exists("results/q10_sample.csv", "results/q10_overcommit.csv"):
    q10 = pd.read_csv("results/q10_sample.csv")
    q10s = pd.read_csv("results/q10_overcommit.csv")
    known_row = q10s[q10s["subset"].str.contains("100%", na=False)]
    if len(known_row):
        sub_txt = (
            f"Fully known bins: weighted CPU over-commit = {known_row.iloc[0]['cpu_over_w_pct']:.1f}%"
            f" | memory = {known_row.iloc[0]['mem_over_w_pct']:.1f}%"
        )
    else:
        sub_txt = "5-minute (machine, bin) intervals with 100% known task requests"

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11.4, 4.5))
    bins = np.linspace(0, 2.5, 50)
    for ax, rcol, ucol, title in [
        (ax1, "cpu_req_util", "cpu_used_util", "CPU (ratio to machine capacity)"),
        (ax2, "mem_req_util", "mem_used_util", "Memory (ratio to machine capacity)"),
    ]:
        ax.hist(q10[rcol].clip(upper=2.5), bins=bins, alpha=0.65, color=CORAL, density=True, label="Requested (req / cap)")
        ax.hist(q10[ucol].clip(upper=2.5), bins=bins, alpha=0.65, color=TEAL, density=True, label="Used (used / cap)")
        ax.axvline(1.0, color=NAVY, ls="--", lw=1.6, label="Capacity = 100%")
        ax.set_xlabel("Ratio to machine capacity")
        ax.set_ylabel("Density")
        ax.set_title(title)
        ax.legend(fontsize=8.5)
    save(fig, "fig05_overcommit.png",
         "Over-commitment of reserved resources",
         sub_txt)

# Fig 6: Noisy neighbor check (machine level vs within-task)
if exists("results/q11_correlations.csv", "results/q11_by_tasks.csv", "results/q11_by_cpu.csv"):
    corr_df = pd.read_csv("results/q11_correlations.csv").set_index("level")
    bt = pd.read_csv("results/q11_by_tasks.csv").sort_values("tasks_bin")
    bc = pd.read_csv("results/q11_by_cpu.csv").sort_values("cpu_bin")

    fig, axes = plt.subplots(2, 2, figsize=(12.0, 7.6))

    bt_m = bt.dropna(subset=["avg_cpi"])
    base_cpi = bt_m["avg_cpi"].iloc[0]
    bt_m_lbls = [f"{clean_label(b)}\n(n={int(n):,})" for b, n in zip(bt_m["tasks_bin"], bt_m["n_bins"])]
    b1 = axes[0, 0].bar(bt_m_lbls, bt_m["avg_cpi"], color=[SLATE, AMBER, CORAL][:len(bt_m)], width=0.55)
    y_top_m = bt_m["avg_cpi"].max() * 1.24
    for i, b in enumerate(b1):
        delta = "ref." if i == 0 else f"{(b.get_height() / base_cpi - 1) * 100:+.1f}%"
        axes[0, 0].text(b.get_x() + b.get_width() / 2, b.get_height() + y_top_m * 0.025,
                        f"{b.get_height():.2f} ({delta})", ha="center", va="bottom", fontsize=8.4)
    axes[0, 0].set_ylim(0, y_top_m)
    axes[0, 0].set_ylabel("Average CPI")
    axes[0, 0].set_title(f"Machine level: task count (r = {corr_df.loc['machine', 'corr_n_tasks']:+.4f})")
    axes[0, 0].grid(axis="x", visible=False)

    bt_t = bt.dropna(subset=["rel_cpi_pct"])
    bt_t_lbls = [f"{clean_label(b)}\n(n={int(n):,})" for b, n in zip(bt_t["tasks_bin"], bt_t["n_task_obs"])]
    b2 = axes[0, 1].bar(bt_t_lbls, bt_t["rel_cpi_pct"], color=TEAL, width=0.55)
    axes[0, 1].axhline(0, color=NAVY, lw=1.0)
    span_t = max(bt_t["rel_cpi_pct"].abs().max() * 1.6, 5.0)
    for b in b2:
        v = b.get_height()
        offset = span_t * 0.04 if v >= 0 else -span_t * 0.04
        va = "bottom" if v >= 0 else "top"
        axes[0, 1].text(b.get_x() + b.get_width() / 2, v + offset,
                        f"{v:+.2f}%", ha="center", va=va, fontsize=8.4)
    axes[0, 1].set_ylim(-span_t, span_t)
    axes[0, 1].set_ylabel("Within-task CPI deviation (%)")
    axes[0, 1].set_title(f"Within-task: task count (r = {corr_df.loc['within_task', 'corr_n_tasks']:+.4f})")
    axes[0, 1].grid(axis="x", visible=False)

    bc_m = bc.dropna(subset=["avg_cpi"])
    bc_m_lbls = [f"{clean_label(b)}\n(n={int(n):,})" for b, n in zip(bc_m["cpu_bin"], bc_m["n_bins"])]
    axes[1, 0].plot(bc_m_lbls, bc_m["avg_cpi"], color=NAVY, marker="o", lw=2.2)
    pad_m = max((bc_m["avg_cpi"].max() - bc_m["avg_cpi"].min()) * 0.35, 0.3)
    axes[1, 0].set_ylim(bc_m["avg_cpi"].min() - pad_m, bc_m["avg_cpi"].max() + pad_m)
    axes[1, 0].set_ylabel("Average CPI")
    axes[1, 0].set_xlabel("Machine CPU utilization")
    plt.setp(axes[1, 0].get_xticklabels(), rotation=18, ha="right", fontsize=8.2)
    axes[1, 0].set_title(f"Machine level: CPU util (r = {corr_df.loc['machine', 'corr_cpu_util']:+.4f})")

    bc_t = bc.dropna(subset=["rel_cpi_pct"])
    bc_t_lbls = [f"{clean_label(b)}\n(n={int(n):,})" for b, n in zip(bc_t["cpu_bin"], bc_t["n_task_obs"])]
    axes[1, 1].plot(bc_t_lbls, bc_t["rel_cpi_pct"], color=TEAL, marker="o", lw=2.2)
    axes[1, 1].axhline(0, color=NAVY, lw=1.0, ls="--")
    span_c = max(bc_t["rel_cpi_pct"].abs().max() * 1.5, 5.0)
    axes[1, 1].set_ylim(-span_c, span_c)
    axes[1, 1].set_ylabel("Within-task CPI deviation (%)")
    axes[1, 1].set_xlabel("Machine CPU utilization")
    plt.setp(axes[1, 1].get_xticklabels(), rotation=18, ha="right", fontsize=8.2)
    axes[1, 1].set_title(f"Within-task: CPU util (r = {corr_df.loc['within_task', 'corr_cpu_util']:+.4f})")

    save(fig, "fig06_noisy_neighbor.png",
         "Noisy neighbor effect: composition bias vs within-task view",
         f"CPI <= p99 ({corr_df.loc['machine', 'p99_cpi']:.2f}); machine-level aggregate vs relative deviation per task")

# Fig 7: User concentration (Pareto) and top CPU waste
if exists("results/q12_users.csv"):
    u = pd.read_csv("results/q12_users.csv")
    n_u = len(u)
    top10_n = max(1, round(n_u * 0.10))
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12.2, 5.0))
    x_pct = np.linspace(0, 100, n_u + 1)

    for col, lbl, col_c in [
        ("n_kills", "KILL", CORAL),
        ("n_tasks", "Tasks", NAVY),
        ("cpu_waste_h", "CPU waste", TEAL),
        ("n_jobs", "Jobs", AMBER),
    ]:
        vals = np.sort(u[col].values)[::-1]
        tot = vals.sum()
        if tot == 0:
            continue
        top10_pct = vals[:top10_n].sum() * 100.0 / tot
        cum = np.concatenate([[0], np.cumsum(vals) / tot * 100.0])
        ax1.plot(x_pct, cum, color=col_c, lw=2.1, label=f"{lbl} (top 10% = {top10_pct:.1f}%)")
    ax1.plot([0, 100], [0, 100], ls=":", color=SLATE, lw=1.2, label="Perfect equality")
    ax1.axvline(10, color="#94A3B8", ls="--", lw=1.1)
    ax1.set_xlim(0, 100)
    ax1.set_ylim(0, 102)
    ax1.set_xlabel("Cumulative share of users (sorted by volume, %)")
    ax1.set_ylabel("Cumulative share of metric (%)")
    ax1.set_title(f"Concentration curves ({n_u} users)")
    ax1.legend(loc="lower right", fontsize=8.3)

    top = u.sort_values("cpu_waste_h", ascending=False).head(10).iloc[::-1].copy()
    tot_w = u["cpu_waste_h"].sum()
    short = [str(s)[:10] + "..." for s in top["user"]]
    bars = ax2.barh(short, top["cpu_waste_h"], color=TEAL)
    for b in bars:
        w_val = b.get_width()
        ax2.text(w_val + top["cpu_waste_h"].max() * 0.015, b.get_y() + b.get_height() / 2,
                 f"{w_val:,.0f} h ({w_val / tot_w * 100:.1f}%)", va="center", fontsize=8.2)
    ax2.set_xlim(0, top["cpu_waste_h"].max() * 1.40)
    ax2.set_xlabel("Wasted CPU (over-requested task-hours)")
    ax2.set_title("Top 10 users by CPU waste")
    ax2.grid(axis="y", visible=False)
    save(fig, "fig07_user_pareto.png",
         "User concentration and CPU waste",
         f"The top {top10_n} users (10%) generate most workload and interruptions")

# Fig 8: Spark performance benchmarks
if exists("results/ext1_perf.csv"):
    p = pd.read_csv("results/ext1_perf.csv").drop_duplicates(
        subset=["master", "cores", "shuffle_partitions", "cache"], keep="last"
    )
    fig, (ax1, ax2, ax3) = plt.subplots(1, 3, figsize=(13.2, 4.6))

    sc = p[(p["shuffle_partitions"] == 200) & (p["cache"] == 1)].sort_values("cores")
    if len(sc):
        t_ref = sc.iloc[0]["time_s"]
        bars1 = ax1.bar([f"{int(c)} core{'s' if c > 1 else ''}" for c in sc["cores"]], sc["time_s"], color=NAVY, width=0.58)
        y_top1 = sc["time_s"].max() * 1.28
        for b in bars1:
            t = b.get_height()
            ax1.text(b.get_x() + b.get_width() / 2, t + y_top1 * 0.025,
                     f"{t:.1f}s\n({t_ref / t:.2f}x)", ha="center", va="bottom", fontsize=8.2)
        ax1.set_ylim(0, y_top1)
    ax1.set_ylabel("Execution time (s)")
    ax1.set_title("Core scaling (shuffle=200, cache=on)")
    ax1.grid(axis="x", visible=False)

    sh = p[(p["master"] == "local[*]") & (p["cache"] == 1)].sort_values("shuffle_partitions")
    if len(sh):
        best_idx = sh["time_s"].idxmin()
        sh_colors = [TEAL if idx == best_idx else AMBER for idx in sh.index]
        bars2 = ax2.bar([str(int(s)) for s in sh["shuffle_partitions"]], sh["time_s"], color=sh_colors, width=0.55)
        y_top2 = sh["time_s"].max() * 1.25
        for b in bars2:
            ax2.text(b.get_x() + b.get_width() / 2, b.get_height() + y_top2 * 0.025,
                     f"{b.get_height():.2f}s", ha="center", va="bottom", fontsize=8.5, fontweight="bold")
        ax2.set_ylim(0, y_top2)
    ax2.set_xlabel("spark.sql.shuffle.partitions")
    ax2.set_title("Shuffle partitions (local[*], cache=on)")
    ax2.grid(axis="x", visible=False)

    ca = p[(p["master"] == "local[*]") & (p["shuffle_partitions"] == 200)].sort_values("cache")
    if len(ca) == 2:
        labels_c = ca["cache"].map({0: "No cache", 1: "With cache"})
        bars3 = ax3.bar(labels_c, ca["time_s"], color=[CORAL, TEAL], width=0.5)
        y_top3 = ca["time_s"].max() * 1.25
        for b in bars3:
            ax3.text(b.get_x() + b.get_width() / 2, b.get_height() + y_top3 * 0.025,
                     f"{b.get_height():.2f}s", ha="center", va="bottom", fontsize=9, fontweight="bold")
        ax3.set_ylim(0, y_top3)
        gain_cache = f" | cache speedup: {ca.iloc[0]['time_s'] / ca.iloc[1]['time_s']:.2f}x"
    else:
        gain_cache = ""
    ax3.set_title("Caching impact (3 actions)")
    ax3.grid(axis="x", visible=False)

    save(fig, "fig08_spark_perf.png",
         "Spark performance benchmarks",
         f"Core scaling, shuffle partitions, and caching{gain_cache}")