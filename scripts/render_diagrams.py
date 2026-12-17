"""Render the architecture and ADF pipeline diagrams in images/ (matplotlib, no Azure needed)."""
from pathlib import Path

import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch

IMG = Path("images")
plt.rcParams.update({"svg.fonttype": "none", "svg.hashsalt": "fixed"})
IMG.mkdir(exist_ok=True)
INK, INK2, GRID = "#191919", "#666666", "#d9d9d9"
FILL = {"src": "#f6f6f6", "bronze": "#f6e3d3", "silver": "#e8edf2", "gold": "#fbefc9",
        "azure": "#e6f0fb", "serve": "#e9f6ee", "ctl": "#f2eefc"}
EDGE = {"src": "#9a9a9a", "bronze": "#b0703c", "silver": "#7d8b99", "gold": "#c99700",
        "azure": "#257de0", "serve": "#008a17", "ctl": "#6a4ce2"}


def box(ax, x, y, w, h, title, lines, kind):
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.02,rounding_size=0.08",
                                fc=FILL[kind], ec=EDGE[kind], lw=1.6))
    ax.text(x + 0.12, y + h - 0.28, title, fontsize=11, fontweight="bold", color=INK, va="top")
    for i, t in enumerate(lines):
        ax.text(x + 0.12, y + h - 0.68 - 0.3 * i, t, fontsize=8.6, color=INK2, va="top")


def arrow(ax, x1, y1, x2, y2, label=None):
    ax.annotate("", xy=(x2, y2), xytext=(x1, y1),
                arrowprops=dict(arrowstyle="-|>", color=INK2, lw=1.4, mutation_scale=14))
    if label:
        ax.text((x1 + x2) / 2, (y1 + y2) / 2 + 0.12, label, fontsize=8, color=INK2, ha="center")


def architecture():
    fig, ax = plt.subplots(figsize=(15, 6.4), dpi=110)
    ax.set_xlim(0, 15)
    ax.set_ylim(0.1, 6.0)
    ax.axis("off")
    ax.text(0.2, 5.9, "Azure lakehouse architecture — synthetic claims & EHR data",
             fontsize=16, fontweight="bold", color=INK, va="top")

    box(ax, 0.2, 3.0, 2.3, 2.2, "Sources", ["Python generator", "members (CSV)", "claims (CSV)",
                                             "encounters (JSON)"], "src")
    box(ax, 3.0, 3.0, 2.3, 2.2, "ADLS Gen2 landing", ["landing/<source>/", "  yyyy/MM/dd/", "copied by ADF",
                                                       "immutable drops"], "azure")
    box(ax, 5.8, 3.0, 2.6, 2.2, "Bronze", ["raw strings, as landed", "+ _source_file", "+ _ingest_ts",
                                           "partition _batch_date"], "bronze")
    box(ax, 8.9, 3.0, 2.8, 2.2, "Silver", ["typed + de-identified", "DQ rules → quarantine",
                                           "dedupe, JSON flatten", "dim_member SCD Type 2"], "silver")
    box(ax, 12.2, 3.0, 2.6, 2.2, "Gold", ["fact_claim (point-in-", "  time plan via SCD2)",
                                          "agg by month / plan", "agg by provider"], "gold")
    for x1, x2 in [(2.5, 3.0), (5.3, 5.8), (8.4, 8.9), (11.7, 12.2)]:
        arrow(ax, x1, 4.1, x2, 4.1)

    box(ax, 5.8, 0.4, 5.9, 1.9, "Orchestration & security",
        ["ADF: tumbling-window trigger → Copy → GetMetadata",
         "  → Databricks bronze / silver / gold activities",
         "Managed identities · Key Vault-backed hash salt",
         "Retries · failure alert · idempotent partition overwrite"], "ctl")
    box(ax, 12.2, 0.4, 2.6, 1.9, "Serving",
        ["Power BI / Synapse SQL", "Snowflake (COPY INTO,", "  stream + task)"], "serve")
    arrow(ax, 13.5, 3.0, 13.5, 2.3)
    for x in (7.1, 10.3):
        ax.plot([x, x], [2.3, 3.0], color=EDGE["ctl"], lw=1.2, ls=(0, (3, 3)))
    box(ax, 0.2, 0.4, 5.1, 1.9, "Storage format", ["Delta Lake on Databricks / Synapse / Fabric",
                                                    "Parquet locally & in CI (same code path)",
                                                    "--format delta | parquet"], "src")
    ax.text(0.2, 0.12, "Diagram of the reference design in this repo. The code runs locally with PySpark; "
             "the ADF JSON in adf/ targets an Azure deployment.", fontsize=8.5, color=INK2, va="bottom")
    fig.savefig(IMG / "architecture.svg", facecolor="white", bbox_inches="tight", pad_inches=0.15)
    plt.close(fig)


def adf_flow():
    fig, ax = plt.subplots(figsize=(15, 3.1), dpi=110)
    ax.set_xlim(0, 15)
    ax.set_ylim(0.15, 3.15)
    ax.axis("off")
    ax.text(0.2, 3.1, "ADF pipeline pl_claims_medallion (from adf/pipeline/pl_claims_medallion.json)",
             fontsize=13, fontweight="bold", color=INK, va="top")
    steps = [("Set variable", ["landing folder", "yyyy/MM/dd"]),
             ("Copy", ["Blob outbound →", "ADLS landing"]),
             ("Get Metadata", ["claims files", "exist?"]),
             ("If Condition", ["false → Fail", "NO_SOURCE_FILES"]),
             ("Databricks", ["--layers bronze"]),
             ("Databricks", ["--layers silver", "DQ · SCD2 · PHI"]),
             ("Databricks", ["--layers gold"])]
    w, gap = 1.75, 0.32
    for i, (title, lines) in enumerate(steps):
        x = 0.2 + i * (w + gap)
        box(ax, x, 0.9, w, 1.7, title, lines, "azure" if i < 4 else "ctl")
        if i:
            arrow(ax, x - gap, 1.75, x, 1.75)
    ax.text(0.2, 0.35, "Trigger: tumbling window, 24h, maxConcurrency 1, passes batchDate = windowStart · "
            "Silver failure → Web activity posts to an alerting Logic App", fontsize=8.8, color=INK2)
    fig.savefig(IMG / "adf_pipeline.svg", facecolor="white", bbox_inches="tight", pad_inches=0.15)
    plt.close(fig)


if __name__ == "__main__":
    architecture()
    adf_flow()
    print("wrote images/architecture.svg, images/adf_pipeline.svg")
