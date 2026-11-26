"""Print a readable preview of a completed preprocessing run."""
import argparse
import json
from pathlib import Path

from pyspark.sql import SparkSession


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", default="data/curated/cfpb")
    parser.add_argument("--rows", type=int, default=10)
    args = parser.parse_args()
    root = Path(args.output)
    report = root / "quality_report.json"
    if not report.exists():
        raise SystemExit(f"No quality report at {report}; run preprocessing first.")
    print("QUALITY REPORT", flush=True)
    print(json.dumps(json.loads(report.read_text(encoding="utf-8")), indent=2), flush=True)
    spark = SparkSession.builder.appName("cfpb-processing-inspection").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    try:
        for name in ("curated", "aggregates", "quarantine"):
            print(f"\n{name.upper()} SCHEMA AND SAMPLE", flush=True)
            frame = spark.read.parquet(str(root / name))
            frame.printSchema()
            frame.show(args.rows, truncate=40, vertical=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
