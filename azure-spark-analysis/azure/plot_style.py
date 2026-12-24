import matplotlib.pyplot as plt

BLUE, ORANGE, AQUA, GRAY = "#257de0", "#f47230", "#00b894", "#b5b5b5"
INK, MUTED = "#191919", "#666666"

plt.rcParams.update({
    "figure.facecolor": "white", "axes.facecolor": "white", "font.family": "DejaVu Sans",
    "axes.spines.top": False, "axes.spines.right": False, "axes.edgecolor": "#cccccc",
    "axes.grid": True, "axes.grid.axis": "y", "grid.color": "#ececec", "axes.axisbelow": True,
    "axes.titlesize": 11, "axes.titleweight": "bold", "axes.titlelocation": "left",
    "axes.labelcolor": MUTED, "xtick.color": MUTED, "ytick.color": MUTED, "text.color": INK,
    "legend.frameon": False, "lines.linewidth": 2,
})


def label_bars(ax, bars, fmt="{:.0f}%"):
    """Write each bar's value just above it."""
    for bar in bars:
        value = bar.get_height()
        text = "<1%" if fmt == "{:.0f}%" and value < 0.5 else fmt.format(value)
        ax.annotate(text, (bar.get_x() + bar.get_width() / 2, value),
                    xytext=(0, 3), textcoords="offset points", ha="center", fontsize=8.5)


def grouped_bars(ax, names, series, fmt="{:.0f}%"):
    """Draw side-by-side bars; series is a list of (label, values, colour)."""
    width = 0.8 / len(series)
    for i, (label, values, colour) in enumerate(series):
        x = [k + (i - (len(series) - 1) / 2) * width for k in range(len(names))]
        label_bars(ax, ax.bar(x, values, width * 0.94, color=colour, label=label), fmt)
    ax.set_xticks(range(len(names)), names)


def save(fig, name):
    fig.tight_layout(w_pad=3)
    fig.savefig(f"azure_figures/{name}.png", dpi=170, bbox_inches="tight")
    plt.close(fig)
