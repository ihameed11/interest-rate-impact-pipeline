"""Draws the pipeline methodology figure for the report (report/methodology.png/.pdf)."""
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch

W, H = 16, 7.2
fig, ax = plt.subplots(figsize=(W, H))
ax.set_xlim(0, W); ax.set_ylim(0, H); ax.axis("off")

C = {"py": "#e8eef8", "az": "#dcebf7", "hd": "#fdf0d8", "sp": "#fbe3e2", "pg": "#e3f1e4", "src": "#ffffff"}

def zone(x, y, w, h, label, color, edge):
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.02,rounding_size=0.15",
                                fc=color, ec=edge, lw=1.2, ls="--" if color == "none" else "-", zorder=0))
    ax.text(x + 0.12, y + h - 0.12, label, ha="left", va="top", fontsize=9.5, weight="bold", color=edge)

def box(x, y, title, body, color, w=2.3, h=1.15):
    ax.add_patch(FancyBboxPatch((x - w/2, y - h/2), w, h, boxstyle="round,pad=0.02,rounding_size=0.12",
                                fc=color, ec="#444444", lw=1.1, zorder=2))
    ax.text(x, y + h/2 - 0.1, title, ha="center", va="top", fontsize=10, weight="bold", zorder=3)
    ax.text(x, y + h/2 - 0.38, body, ha="center", va="top", fontsize=8.3, zorder=3, linespacing=1.35)
    return (x, y, w, h)

def arrow(a, b, label="", side="right", style="-|>", rad=0.0, lx=0, ly=0.13):
    (x1, y1, w1, h1), (x2, y2, w2, h2) = a, b
    if side == "right":   p1, p2 = (x1 + w1/2, y1), (x2 - w2/2, y2)
    elif side == "down":  p1, p2 = (x1, y1 - h1/2), (x2, y2 + h2/2)
    ax.annotate("", xy=p2, xytext=p1, zorder=4,
                arrowprops=dict(arrowstyle=style, color="#333333", lw=1.2,
                                connectionstyle=f"arc3,rad={rad}", shrinkA=2, shrinkB=2))
    if label:
        ax.text((p1[0] + p2[0])/2 + lx, (p1[1] + p2[1])/2 + ly, label, ha="center",
                va="bottom", fontsize=7.8, style="italic", color="#333333", zorder=5)

# ---------------- zones
zone(0.15, 4.0, 2.75, 3.05, "Data sources (2 APIs)", "none", "#777777")
zone(9.3, 4.0, 6.55, 3.05, "Hadoop 3.4.1 (Docker)", C["hd"], "#b07a12")
zone(3.35, 0.25, 2.7, 3.2, "Azure Blob (ADLS Gen2)", C["az"], "#3f74ad")
zone(6.4, 0.25, 2.9, 3.2, "Spark 3.5.3 (Docker)", C["sp"], "#b84845")

# ---------------- row 1: collection and MapReduce
src1 = box(1.52, 6.15, "SEC Financial Statements", "27 quarterly zip files\n2020 Q1 – 2026 Q3", C["src"], w=2.45, h=0.85)
src2 = box(1.52, 5.2, "SEC company tickers", "JSON API · 10,399 firms", C["src"], w=2.45, h=0.72)
src3 = box(1.52, 4.4, "NY Fed EFFR", "JSON API · daily 2019–2026", C["src"], w=2.45, h=0.72)
ing  = box(4.15, 5.2, "1  Ingest", "Python (requests)\nupload to Blob raw/", C["py"])
prep = box(7.0, 5.2, "2  Prepare", "Python: extract num.txt,\nlist 42,719 annual\nreports (10-K)", C["py"])
hdfs = box(10.75, 5.2, "HDFS", "NameNode +\n2 DataNodes\n(replication 2)", "#ffffff", w=2.2)
mr   = box(14.2, 5.2, "3  MapReduce (YARN)", "Hadoop Streaming, Python\nmapper + reducer\n2 NodeManagers\n→ 461,425 facts", "#ffffff", w=2.6, h=1.45)

# ---------------- row 2: storage, Spark, database, follow-up
blob = box(4.7, 1.75, "raw/  ·  processed/", "source zips & JSON\nfacts.tsv · 10-K list\nParquet result tables", "#ffffff", w=2.4, h=1.5)
spk  = box(7.85, 1.75, "4  PySpark", "master + 2 workers\nreads Blob (abfss://)\ncompany-years → ratios\n→ RQ1 · RQ2 · RQ3", "#ffffff", w=2.5, h=1.5)
pg   = box(10.55, 1.75, "PostgreSQL 16", "result tables\n(written via JDBC)", C["pg"], w=2.1)
fol  = box(13.05, 1.75, "5  Follow-up", "Python + SQL\nDiD regression\nWilcoxon tests", C["py"], w=2.1)
out  = box(15.25, 1.75, "Output", "figures\nfindings.md", "#ffffff", w=1.3)

# ---------------- arrows
for s in (src1, src2, src3):
    arrow(s, ing)
arrow(ing, prep, "via raw/", ly=0.15)
arrow(prep, hdfs, "hdfs put")
arrow(hdfs, mr)
ax.annotate("", xy=(5.6, 2.5), xytext=(14.2, 5.2 - 1.45/2), zorder=4,
            arrowprops=dict(arrowstyle="-|>", color="#333333", lw=1.2, connectionstyle="arc3,rad=-0.08"))
ax.text(10.6, 3.55, "facts.tsv → Blob processed/", fontsize=7.8, style="italic", ha="center")
ax.annotate("", xy=(4.15, 2.5), xytext=(4.15, 5.2 - 1.15/2), zorder=4,
            arrowprops=dict(arrowstyle="-|>", color="#333333", lw=1.2))
ax.text(4.05, 3.85, "upload", fontsize=7.8, style="italic", ha="right")
arrow(blob, spk, "read")
arrow(spk, pg, "write")
arrow(pg, fol, "SQL")
arrow(fol, out)

ax.text(W/2, 0.02, "Steps 0–5 run in order from one command: run_pipeline.sh  (starts the 10-container cluster, waits until it is ready, logs every run)",
        ha="center", va="bottom", fontsize=9, color="#222222")

plt.tight_layout()
for ext in ("png", "pdf"):
    fig.savefig(f"methodology.{ext}", dpi=300, bbox_inches="tight")
