import os
import pandas as pd
import matplotlib.pyplot as plt
from plot_style import BLUE, ORANGE, AQUA, GRAY, INK, MUTED, grouped_bars, label_bars, save

os.makedirs("azure_figures", exist_ok=True)


def result(name):
    return pd.read_csv(f"azure_results/{name}.csv")


# --- Figure 1: share of VMs versus share of reserved capacity (full trace) ---
cores, life, cat = (result(f"population_by_{k}") for k in ["cores", "lifetime", "category"])
cat = cat.set_index("vm_category").loc[["Interactive", "Delay-insensitive", "Unkown"]]  # sic: spelled so in the data
fig, axes = plt.subplots(1, 3, figsize=(15, 4.6), sharey=True)
panels = [
    (cores, [str(c) for c in cores["vm_core_count"]], "By size: small VMs dominate counts, not capacity", "Virtual cores per VM"),
    (life, [v[3:] for v in life["lifetime"]], "By lifetime: long-lived VMs hold the capacity", "VM lifetime"),
    (cat, ["Interactive", "Delay-\ninsensitive", "Unknown"], "By category: few interactive VMs, large share", "Workload category"),
]
for ax, (df, names, title, xlabel) in zip(axes, panels):
    grouped_bars(ax, names, [("Share of VMs", df["pct_vms"], BLUE), ("Share of core-hours", df["pct_core_h"], ORANGE)])
    ax.set(title=title, xlabel=xlabel, ylim=(0, 100))
axes[0].set_ylabel("Share of total (%)")
axes[0].legend(loc="upper right")
save(fig, "azure_summary")

# --- Figure 2: how much of the reserved CPU is used ---
cdf, line = result("population_cpu_cdf"), result("window_timeline")
fig, axes = plt.subplots(1, 2, figsize=(13, 4.6))
ax = axes[0]
ax.plot(cdf["cpu_pct"], cdf["avg_cpu"], color=BLUE, label="Average CPU over lifetime")
ax.plot(cdf["cpu_pct"], cdf["p95_max_cpu"], color=ORANGE, label="P95 of maximum CPU")
ax.set(title="Averages are low, but peaks are often high (all VMs)", xlabel="CPU utilization (%)",
       ylabel="VMs at or below this level (%)", xlim=(0, 100), ylim=(0, 101))
ax.legend(loc="lower right")
ax = axes[1]
hours = line["timestamp"] / 3600
for col, colour, label in [("allocated_cores", GRAY, "Reserved cores"),
                           ("used_cores_max", ORANGE, "Used, if all 5-min peaks coincide"),
                           ("used_cores_avg", BLUE, "Used, 5-min average")]:
    ax.plot(hours, line[col] / 1000, color=colour)
    ax.annotate(label, (hours.iloc[0], line[col].max() / 1000), xytext=(4, 5), textcoords="offset points", color=INK, fontsize=9)
ax.set(title="Most reserved cores stay idle, even at the peak", xlabel="Hours since trace start (CPU shards 1-5)",
       ylabel="Thousand cores", ylim=(0, line["allocated_cores"].max() / 1000 * 1.12), xlim=(0, hours.max()))
save(fig, "azure_utilization")

# --- Figure 3: what predicts a VM's average CPU ---
pred = result("population_predictors").sort_values("variance_explained_pct")
fig, ax = plt.subplots(figsize=(8.5, 3.6))
owner = pred["grouping"].str.contains("Subscription|Deployment")
bars = ax.barh(pred["grouping"], pred["variance_explained_pct"], 0.6, color=[BLUE if o else GRAY for o in owner])
ax.bar_label(bars, fmt="%.1f%%", padding=4, fontsize=9)
ax.grid(False)
ax.set(title="Who owns the VM predicts its CPU far better than its size", xlim=(0, 60),
       xlabel="Variance of per-VM average CPU explained (%, adjusted for number of groups)")
save(fig, "azure_predictors")

# --- Figure 4: concentration across subscriptions ---
subs = result("population_subscriptions")
fig, ax = plt.subplots(figsize=(8.5, 4.8))
x = [100 * (i + 1) / len(subs) for i in range(len(subs))]
for col, colour, label in [("n_vms", BLUE, "VMs created"), ("core_h", ORANGE, "Core-hours reserved"),
                           ("used_core_h", AQUA, "Core-hours used")]:
    ranked = subs[col].sort_values(ascending=False)
    share = (ranked.cumsum() / ranked.sum() * 100).to_numpy()
    top10 = share[round(len(subs) * 0.10) - 1]
    ax.plot(x, share, color=colour, label=f"{label}: top 10% hold {top10:.0f}%")
ax.axvline(10, color=MUTED, linewidth=0.8)
ax.plot([0, 100], [0, 100], color=GRAY, linewidth=1)
ax.annotate("Equal shares", (62, 58), color=MUTED, fontsize=9)
ax.set(title="A few subscriptions account for most of the platform", xlim=(0, 100), ylim=(0, 101),
       xlabel="Subscriptions, largest first (%)", ylabel="Cumulative share (%)")
ax.legend(loc="lower right")
save(fig, "azure_subscription_pareto")

# --- Figure 5: Spark benchmark (median of the repetitions; whiskers show min and max) ---
bench = (
    result("benchmark").groupby(["format", "cores", "shuffle_partitions", "cache"])["time_s"]
    .agg(["median", "min", "max", "count"]).reset_index()
)
bench.to_csv("azure_results/benchmark_summary.csv", index=False)
fig, axes = plt.subplots(1, 3, figsize=(15, 4.6))
names = {"csv": ("CSV (gzip)", ORANGE), "parquet": ("Parquet", BLUE)}
for fmt, (label, colour) in names.items():
    d = bench[(bench["format"] == fmt) & (bench["shuffle_partitions"] == 32) & (bench["cache"] == 1)]
    axes[0].errorbar(d["cores"], d["median"], [d["median"] - d["min"], d["max"] - d["median"]],
                     color=colour, marker="o", markersize=7, capsize=3, label=label)
axes[0].set_xscale("log", base=2)
axes[0].set_xticks([1, 2, 4, 8], ["1", "2", "4", "8"])
axes[0].minorticks_off()
axes[0].set(title="Core scaling by storage format", xlabel="Local cores (cached, 32 partitions)", ylabel="Elapsed time (s)")
axes[0].set_ylim(0)
axes[0].legend()
base = bench[(bench["cores"] == 8) & (bench["shuffle_partitions"] == 32)].set_index(["format", "cache"])["median"]
grouped_bars(axes[1], ["CSV (gzip)", "Parquet"], [
    ("Cached", [base["csv", 1], base["parquet", 1]], BLUE),
    ("Not cached", [base["csv", 0], base["parquet", 0]], ORANGE)], "{:.0f}s")
axes[1].set(title="Effect of caching across four actions", xlabel="8 cores, 32 partitions")
axes[1].legend()
d = bench[(bench["format"] == "parquet") & (bench["cores"] == 8) & (bench["cache"] == 1)]
label_bars(axes[2], axes[2].bar(d["shuffle_partitions"].astype(str), d["median"], 0.55, color=BLUE), "{:.0f}s")
axes[2].set(title="Shuffle partitions", xlabel="spark.sql.shuffle.partitions (Parquet, 8 cores, cached)")
save(fig, "spark_benchmark")

# --- Figure 6 (Q11): guessing the CPU use of new VMs from past VMs ---
q11 = result("q11_prediction_test")
names = ["Same guess\nfor all", "VM size", "Customer", "Customer\n+ size"]
colours = [GRAY, GRAY, BLUE, BLUE]
fig, axes = plt.subplots(1, 2, figsize=(12, 4.4))
label_bars(axes[0], axes[0].bar(names, q11["mean_error_points"], 0.6, color=colours), "{:.1f}")
axes[0].set(title="Average error (lower is better)", ylabel="Error in CPU points", xlabel="Guess based on")
label_bars(axes[1], axes[1].bar(names, q11["pct_within_10_points"], 0.6, color=colours))
axes[1].set(title="Good guesses (higher is better)", ylabel="New VMs with an error of 10 points or less (%)",
            xlabel="Guess based on", ylim=(0, 100))
save(fig, "azure_q11_prediction")

# --- Figure 7 (Q12): wasted CPU by customer group ---
q12 = result("q12_waste_by_customer_group")
names = ["Biggest 1%", "Next 9%", "Other 90%"]
fig, axes = plt.subplots(1, 2, figsize=(12, 4.4))
grouped_bars(axes[0], names, [("Reserved core-hours", q12["pct_reserved"], ORANGE), ("Unused core-hours", q12["pct_wasted"], AQUA)])
axes[0].set(title="Big customers hold most of the unused CPU", ylabel="Share of total (%)", xlabel="Customers, by reserved core-hours", ylim=(0, 60))
axes[0].legend()
label_bars(axes[1], axes[1].bar(names, q12["cpu_used_pct"], 0.55, color=BLUE), "{:.1f}%")
axes[1].set(title="But every group uses very little", ylabel="Used part of the reserved CPU (%)", xlabel="Customers, by reserved core-hours", ylim=(0, 20))
save(fig, "azure_q12_waste")
