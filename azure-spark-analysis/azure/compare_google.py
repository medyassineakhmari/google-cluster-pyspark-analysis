import pandas as pd
import matplotlib.pyplot as plt
from plot_style import BLUE, ORANGE, grouped_bars, save

g_corr = pd.read_csv("google_results/q8_summary.csv").iloc[0]["corr_cpu_avg"]
g_users = pd.read_csv("google_results/q12_users.csv")
a_total = pd.read_csv("azure_results/population_summary.csv").iloc[0]
a_subs = pd.read_csv("azure_results/population_subscriptions.csv")


def top10_share(values):
    """Share (%) held by the largest 10% of owners."""
    return values.nlargest(max(1, round(len(values) * 0.10))).sum() / values.sum() * 100


comparison = pd.DataFrame([
    ("CPU-hours used / reserved", g_users["cpu_used_h"].sum() / g_users["cpu_req_h"].sum() * 100, a_total["weighted_cpu_pct"], "%"),
    ("Correlation, CPU reserved vs CPU used", g_corr, a_total["corr_cores_used_cores"], "Pearson r"),
    ("Top 10% share: tasks / VMs", top10_share(g_users["n_tasks"]), top10_share(a_subs["n_vms"]), "%"),
    ("Top 10% share: CPU-hours reserved", top10_share(g_users["cpu_req_h"]), top10_share(a_subs["core_h"]), "%"),
    ("Top 10% share: CPU-hours used", top10_share(g_users["cpu_used_h"]), top10_share(a_subs["used_core_h"]), "%"),
], columns=["metric", "google", "azure", "unit"]).round(4)
comparison.to_csv("azure_results/google_azure_comparison.csv", index=False)
print(comparison.to_string(index=False), "\nGoogle users:", len(g_users))

fig, axes = plt.subplots(1, 3, figsize=(15, 4.6), gridspec_kw={"width_ratios": [1, 1, 2]})
c = comparison
for ax, i, title, name, fmt, top in [
    (axes[0], 0, "CPU used, as % of reserved", "CPU-hours", "{:.1f}%", 100),
    (axes[1], 1, "Reserved vs used CPU", "Pearson correlation", "{:.2f}", 1),
]:
    grouped_bars(ax, [name], [("Google 2011", [c.google[i]], ORANGE), ("Azure 2017", [c.azure[i]], BLUE)], fmt)
    ax.set(title=title, ylim=(0, top), xlim=(-0.8, 0.8))
grouped_bars(axes[2], ["Tasks / VMs", "CPU-hours reserved", "CPU-hours used"],
             [("Google 2011", c.google[2:], ORANGE), ("Azure 2017", c.azure[2:], BLUE)])
axes[2].set(title="Share held by the top 10% of users / subscriptions", ylim=(0, 112))
axes[2].set_yticks(range(0, 101, 20))
axes[0].legend()
save(fig, "google_azure_comparison")
