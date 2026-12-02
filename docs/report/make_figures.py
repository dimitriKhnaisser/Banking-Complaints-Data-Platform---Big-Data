"""Create the report figures from MongoDB (Part 3 queries) and the dashboard screenshot.

Run from the project root, with MongoDB loaded:
    python docs/report/make_figures.py
"""
import sys
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch  # noqa: E402
from PIL import Image  # noqa: E402

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from database.config import get_db  # noqa: E402
from database.queries import run_query  # noqa: E402

OUT = Path(__file__).parent / "figures"
OUT.mkdir(parents=True, exist_ok=True)
FEDERAL, PRIVATE = "#1f5fa8", "#e08a2c"
plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 10})


def architecture():
    fig, ax = plt.subplots(figsize=(11, 3.8))
    ax.set_xlim(0, 110)
    ax.set_ylim(0, 38)
    ax.axis("off")
    width, gap = 15.0, 3.0
    boxes = [
        ("CFPB\nhistorical ZIP\n+ search API", None),
        ("Python collectors\nfull load + API\n(24 h scheduler)", "Part 1"),
        ("MinIO\nraw zone,\nmanifests,\nchecksums", "Part 1"),
        ("Apache Spark\nclean, validate,\ndeduplicate", "Part 2"),
        ("MongoDB\ncomplaints +\nmonthly\naggregates", "Part 3"),
        ("Streamlit\ndashboard", "Part 5"),
    ]
    xs = [1 + i * (width + gap) for i in range(len(boxes))]
    # One shared frame and label for the two Part 1 components.
    ax.add_patch(FancyBboxPatch((xs[1] - 1.2, 10.5), 2 * width + gap + 2.4, 21, boxstyle="round,pad=0.3",
                                fc="#f6f8fc", ec="#1f5fa8", lw=1, ls="--"))
    labels = {"Source": xs[0] + width / 2, "Part 1": xs[1] + width + gap / 2}
    for x, (_, part) in zip(xs, boxes):
        if part and part != "Part 1":
            labels[part] = x + width / 2
    for text, x in labels.items():
        ax.text(x, 34, text, ha="center", va="center", fontsize=9, fontweight="bold", color="#1f5fa8")
    for x, (text, _) in zip(xs, boxes):
        ax.add_patch(FancyBboxPatch((x, 12), width, 17, boxstyle="round,pad=0.4",
                                    fc="#eef3fa", ec="#1f5fa8", lw=1.2))
        ax.text(x + width / 2, 20.5, text, ha="center", va="center", fontsize=8.5)
    for x in xs[:-1]:
        ax.add_patch(FancyArrowPatch((x + width + 0.6, 20.5), (x + width + gap - 0.6, 20.5),
                                     arrowstyle="-|>", mutation_scale=12, color="#333333"))
    spark_x = xs[3] + width / 2
    ax.add_patch(FancyBboxPatch((xs[3], 1), width, 6.5, boxstyle="round,pad=0.4",
                                fc="#fbefe2", ec=PRIVATE, lw=1.2))
    ax.text(spark_x, 4.25, "Analysis script\n(Part 4)", ha="center", va="center", fontsize=8.5)
    ax.add_patch(FancyArrowPatch((spark_x, 11.4), (spark_x, 8.2), arrowstyle="-|>", mutation_scale=12,
                                 color="#333333"))
    ax.text(55, 37.5, "All services run in Docker Compose", ha="center", fontsize=9, style="italic",
            color="#555555")
    fig.savefig(OUT / "architecture.png", dpi=200, bbox_inches="tight")
    plt.close(fig)


def yearly(db):
    rows = run_query(db, "q1b_yearly_volume_by_loan_type")
    years = sorted({r["year"] for r in rows})
    fig, ax = plt.subplots(figsize=(8, 3.6))
    width = 0.4
    for offset, loan, colour in ((-width / 2, "Federal", FEDERAL), (width / 2, "Private", PRIVATE)):
        values = {r["year"]: r["complaints"] for r in rows if r["loan_type"] == loan}
        bars = ax.bar([y + offset for y in years], [values.get(y, 0) for y in years], width,
                      label=loan, color=colour)
        for year, bar in zip(years, bars):
            if any(r["year"] == year and r["partial"] for r in rows):
                bar.set_hatch("//")
                bar.set_alpha(0.6)
    ax.set_xticks(years)
    ax.set_ylabel("Complaints")
    ax.set_title("Student-loan complaints per year (hatched = incomplete year)")
    ax.legend(frameon=False)
    ax.spines[["top", "right"]].set_visible(False)
    fig.savefig(OUT / "yearly_complaints.png", dpi=200, bbox_inches="tight")
    plt.close(fig)


def issue_mix(db):
    rows = run_query(db, "q2_issue_group_mix_by_loan_type")
    groups = ["Dealing with lender or servicer", "Repayment difficulty", "Credit reporting",
              "Getting a loan", "Other"]
    fig, ax = plt.subplots(figsize=(8, 3.4))
    height = 0.38
    for offset, loan, colour in ((height / 2, "Federal", FEDERAL), (-height / 2, "Private", PRIVATE)):
        share = {r["issue_group"]: r["share"] * 100 for r in rows if r["loan_type"] == loan}
        ys = [len(groups) - i + offset for i in range(len(groups))]
        ax.barh(ys, [share.get(g, 0) for g in groups], height, label=loan, color=colour)
    ax.set_yticks([len(groups) - i for i in range(len(groups))], groups)
    ax.set_xlabel("Share of the loan type's complaints (%)")
    ax.set_title("Issue groups within each loan type, Feb 2016 - Nov 2026")
    ax.legend(frameon=False, loc="lower right")
    ax.spines[["top", "right"]].set_visible(False)
    fig.savefig(OUT / "issue_mix.png", dpi=200, bbox_inches="tight")
    plt.close(fig)


def timeliness(db):
    rows = run_query(db, "q8_companies_by_volume")
    rows = sorted(rows, key=lambda r: r["complaints"])
    fig, ax = plt.subplots(figsize=(8, 3.8))
    names = [r["company"] for r in rows]
    rates = [(r["timely_rate"] or 0) * 100 for r in rows]
    ax.barh(names, rates, color=[FEDERAL if r["federal"] >= r["private"] else PRIVATE for r in rows])
    for i, r in enumerate(rows):
        ax.text(rates[i] + 1, i, f"{rates[i]:.1f}%  (n = {r['complaints']:,})", va="center", fontsize=8)
    ax.set_xlim(0, 125)
    ax.set_xlabel("Timely response rate (%)")
    ax.set_title("Timely response rate, ten companies with most complaints\n"
                 "(blue = mostly federal, orange = mostly private)")
    ax.spines[["top", "right"]].set_visible(False)
    fig.savefig(OUT / "company_timeliness.png", dpi=200, bbox_inches="tight")
    plt.close(fig)


def dashboard_crop():
    source = OUT / "dashboard_overview.png"
    if source.exists():
        image = Image.open(source)
        image.crop((0, 0, image.width, min(image.height, 1450))).save(OUT / "dashboard_top.png")


if __name__ == "__main__":
    database = get_db()
    architecture()
    yearly(database)
    issue_mix(database)
    timeliness(database)
    dashboard_crop()
    print("Figures saved in", OUT)
