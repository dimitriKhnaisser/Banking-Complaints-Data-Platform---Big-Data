"""Create a portable HTML view of a processing quality report."""
import argparse
import html
import json
from pathlib import Path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", default="data/curated/cfpb")
    parser.add_argument("--scope", default="See quality report for scope")
    args = parser.parse_args()
    folder = Path(args.output)
    report = json.loads((folder / "quality_report.json").read_text(encoding="utf-8"))
    labels = [("Retained", "retained_count"), ("Filtered out", "filtered_out_count"),
              ("Rejected", "rejected_count"), ("Duplicate rows removed", "duplicate_row_count")]
    total = report["input_count"]
    bars = "".join(
        f'<div class="row"><span>{label}</span><div class="track"><div class="bar" '
        f'style="width:{100 * report[key] / total if total else 0:.2f}%"></div></div>'
        f'<strong>{report[key]:,}</strong></div>' for label, key in labels)
    warnings = report.get("warnings", []) + report.get("failures", [])
    notes = ", ".join(warnings) if warnings else "No warnings or failures"
    content = f'''<!doctype html><html lang="en"><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>Preprocessing results</title>
<style>body{{font:16px system-ui;background:#f3f6fa;color:#18283d;margin:0;padding:36px}}
main{{max-width:850px;margin:auto;background:white;padding:32px;border-radius:16px;box-shadow:0 4px 24px #15253a15}}
.row{{display:grid;grid-template-columns:190px 1fr 85px;gap:12px;align-items:center;margin:20px 0}}
.track{{background:#e7edf4;height:22px;border-radius:6px}}.bar{{height:100%;background:#2673bf;border-radius:6px}}
small{{color:#516274}}strong{{text-align:right}}@media(max-width:600px){{.row{{grid-template-columns:1fr 1fr}}.track{{grid-column:1/-1;grid-row:auto}}}}</style>
<main><h1>Complaint preprocessing results</h1><p>Selected product: <b>{html.escape(args.scope)}</b></p><p>Input observations: <b>{total:,}</b> &middot;
Quality status: <b>{html.escape(report['status'].upper())}</b></p>{bars}
<p>Reconciled: <b>{'yes' if report['reconciliation']['matches'] else 'no'}</b> &middot;
Retained IDs unique: <b>{'yes' if report['retained_ids_unique'] else 'no'}</b></p>
<p>{html.escape(notes)}</p><small>Generated {html.escape(report['generated_at_utc'])}. Counts describe this processing run only;
they do not represent all complaints. See quality_report.json for field checks and the selected data scope.</small></main></html>'''
    destination = folder / "quality_overview.html"
    destination.write_text(content, encoding="utf-8")
    print(f"Saved {destination}")


if __name__ == "__main__":
    main()
