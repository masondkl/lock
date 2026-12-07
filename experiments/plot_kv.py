"""Plot the throughput/p99 frontier from a KV sweep's measurements.csv."""
import argparse
import csv
from pathlib import Path
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import FuncFormatter

LOCKS = {"cas": ("CAS", "#1867a3", "o"), "mu": ("Mu", "#63768c", "s"),
         "handoff": ("Handoff", "#bd491d", "D"), "declock": ("DecLock", "#008272", "^")}

def unit(v, _):
    if v >= 1e6:
        return f"{v/1e6:g} s"
    if v >= 1000:
        return f"{v/1000:g} ms"
    return f"{v:g} µs"

def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("directory", type=Path)
    args = p.parse_args()
    with (args.directory / "measurements.csv").open(newline="") as f:
        rows = list(csv.DictReader(f))
    if not rows:
        p.error("no completed KV trials")
    twitter = rows[0]["distribution"].startswith("twitter")
    # A separate panel for each GET fraction prevents combining different mixes into a curve.
    groups = sorted({(r["distribution"], int(r["get_percent"])) for r in rows})
    host_counts = [None] if twitter else sorted({int(r["hosts"]) for r in rows})
    fig, axes = plt.subplots(len(groups), len(host_counts), squeeze=False,
                             figsize=(4.8*len(host_counts)+2.4, 3.2*len(groups)+1.5),
                             layout="constrained")
    fig.suptitle("Indexed KV throughput versus p99 latency", size=17, weight="bold")
    for i, (dist, mix) in enumerate(groups):
        for j, hosts in enumerate(host_counts):
            ax = axes[i,j]
            title = {"twitter14":"Twitter cluster 14", "twitter53":"Twitter cluster 53",
                     "uniform":"Uniform", "zipf_0.99":"Zipf 0.99", "zipf_0.5":"Zipf 0.5"}[dist]
            selected = [r for r in rows if r["distribution"] == dist and int(r["get_percent"]) == mix
                        and (hosts is None or int(r["hosts"]) == hosts)]
            if not selected:
                ax.set_visible(False)
                continue
            host_label = f"{hosts} hosts" if hosts is not None else "client-load sweep"
            ax.set_title(f"{title} · {host_label}\n{mix}% GET · {100-mix}% SET", loc="left")
            for key,(label,color,marker) in LOCKS.items():
                pts = sorted((r for r in selected if r["backend"] == key), key=lambda r:int(r["cluster_outstanding"]))
                if not pts:
                    continue
                cap = int(pts[0]["cohort_cap"])
                suffix = f"cap {cap}" if cap else "no cohort"
                field = "pooled_p99_us" if twitter else "worst_client_p99_us"
                ax.plot([float(r["ops_s"])/1e6 for r in pts], [float(r[field]) for r in pts],
                        marker=marker, color=color, lw=2, ms=4,
                        label=f"{label} · depth {pts[0]['depth']} · {suffix}")
            ax.set_yscale("log")
            ax.set_xlim(left=0)
            ax.yaxis.set_major_formatter(FuncFormatter(unit))
            ax.grid(True, alpha=.2)
            if j == len(host_counts)-1:
                ax.legend(loc="center left", bbox_to_anchor=(1,.5), frameon=False, fontsize=8)
    fig.supxlabel("Throughput (million completed KV operations/s)")
    fig.supylabel(("Pooled" if twitter else "Worst-client")+" end-to-end p99 latency")
    for extension in ("png", "pdf"):
        fig.savefig(args.directory / f"kv-frontier.{extension}", dpi=160)
    plt.close(fig)

if __name__ == "__main__":
    main()
