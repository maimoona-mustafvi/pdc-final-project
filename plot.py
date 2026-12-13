"""Turn results.csv into a median table (printed as markdown) and chart.png.

Run:  python plot.py
"""
import csv
import statistics
from collections import defaultdict

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

groups = defaultdict(list)
with open("results.csv", newline="") as f:
    for row in csv.DictReader(f):
        groups[(float(row["work_ms"]), row["lock"], int(row["clients"]))].append(row)

med = {k: {m: statistics.median(float(r[m]) for r in rows) for m in ("throughput", "p50_ms", "p95_ms")}
       for k, rows in groups.items()}

print("| work_ms | lock | clients | bids/s (median of 5) | p50 ms | p95 ms | speed-up vs global |")
print("|---|---|---|---|---|---|---|")
for (work, lock, clients), m in sorted(med.items()):
    speedup = m["throughput"] / med[(work, "global", clients)]["throughput"]
    print(f"| {work:g} | {lock} | {clients} | {m['throughput']:.0f} | {m['p50_ms']:.1f} | {m['p95_ms']:.1f} | {speedup:.2f} |")

fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11, 4.2))
for work, style in ((0, "-"), (1, "--")):
    for lock, color in (("global", "#c0392b"), ("item", "#2471a3")):
        keys = sorted(k for k in med if k[0] == work and k[1] == lock)
        xs = [k[2] for k in keys]
        label = f"{lock} lock, work {work:g} ms"
        ax1.plot(xs, [med[k]["throughput"] for k in keys], style, color=color, marker="o", label=label)
        ax2.plot(xs, [med[k]["p95_ms"] for k in keys], style, color=color, marker="o", label=label)
ax1.set(title="Throughput", xlabel="concurrent bidders", ylabel="bids per second")
ax2.set(title="95th-percentile response time", xlabel="concurrent bidders", ylabel="ms", yscale="log")
for ax in (ax1, ax2):
    ax.grid(alpha=0.3)
ax1.legend(fontsize=8)
fig.tight_layout()
fig.savefig("chart.png", dpi=150)
print("\nwrote chart.png")
