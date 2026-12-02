"""Run the whole pipeline locally on the generated data, without Fabric.

    python scripts/run_local.py --data data --out output

Reads the landing files the same way the bronze notebook does, runs the same transformations
from src/fhir_transforms.py, prints the results and saves every output table as CSV.
"""
from __future__ import annotations

import argparse
import json
import sys
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

from pyspark.sql import SparkSession

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
import fhir_transforms as ft  # noqa: E402

LINES_SCHEMA = "value STRING, _source_file STRING, _export_id STRING, _ingested_at TIMESTAMP"


def local_spark() -> SparkSession:
    return (
        SparkSession.builder.master("local[2]")
        .appName("fhir-deidentification-local")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        # ANSI mode is on by default in Spark 4 (Fabric Runtime 2.0), so the tests run with it on.
        .config("spark.sql.ansi.enabled", "true")
        .getOrCreate()
    )


def read_landing(spark: SparkSession, landing: Path, exports: int | None = None):
    """Read the export folders in order. Each line becomes one row, like spark.read.text in Fabric."""
    folders = sorted(p for p in landing.iterdir() if p.is_dir() and p.name.startswith("export_"))
    if exports:
        folders = folders[:exports]
    rows, transaction_times = [], []
    for folder in folders:
        manifest = json.loads((folder / "manifest.json").read_text(encoding="utf-8"))
        transaction_time = datetime.fromisoformat(manifest["transactionTime"].replace("Z", "+00:00"))
        ingested_at = transaction_time + timedelta(hours=1)
        for output in manifest["output"]:
            relative = f"Files/landing/{folder.name}/{output['url']}"
            with open(folder / output["url"], encoding="utf-8") as fh:
                rows += [(line.rstrip("\n"), relative, folder.name, ingested_at) for line in fh if line.strip()]
        transaction_times.append(transaction_time)
    return spark.createDataFrame(rows, LINES_SCHEMA), max(transaction_times).date().isoformat()


def run_pipeline(spark: SparkSession, landing: Path, exports: int | None = None, crosswalk=None) -> dict:
    """Bronze -> silver -> crosswalk -> de-identified tables -> quality and privacy results.

    Pass the crosswalk from an earlier run to see that keys stay the same across runs.
    """
    lines, as_of = read_landing(spark, landing, exports)
    bronze = ft.bronze_records(lines).localCheckpoint(eager=True)
    silver = {name: df.localCheckpoint(eager=True) for name, df in ft.build_silver(bronze).items()}

    run_at = datetime.now(timezone.utc)
    crosswalk = crosswalk if crosswalk is not None else ft.empty_crosswalk(spark)
    new_keys = ft.new_crosswalk_entries(silver, crosswalk, run_at)
    # Materialize once, as the notebook does by saving the table: uuid() must run only once per row.
    crosswalk = crosswalk.unionByName(new_keys).localCheckpoint(eager=True)

    deid = {name: df.localCheckpoint(eager=True) for name, df in ft.deidentify(silver, crosswalk, as_of).items()}
    leaks = ft.phi_leak_findings(silver, deid).localCheckpoint(eager=True)
    classes, summary = ft.privacy_risk(deid["patient"])
    return {
        "as_of": as_of,
        "bronze": bronze,
        "silver": silver,
        "crosswalk": crosswalk,
        "deid": deid,
        "audit_log": ft.audit_log(spark, silver, str(uuid.uuid4()), run_at),
        "leaks": leaks,
        "privacy_classes": classes,
        "privacy_summary": summary,
        "completeness": ft.completeness(silver),
        "quarantine_summary": ft.quarantine_summary(silver["silver_quarantine"]),
        "dq": ft.dq_results(bronze, silver, crosswalk, deid, leaks, summary),
    }


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Run the FHIR pipeline locally")
    parser.add_argument("--data", default="data")
    parser.add_argument("--out", default="output")
    args = parser.parse_args(argv)

    spark = local_spark()
    spark.sparkContext.setLogLevel("ERROR")
    result = run_pipeline(spark, Path(args.data) / "landing")
    silver, deid = result["silver"], result["deid"]

    print(f"\nAs of {result['as_of']}")
    print(f"Bronze: {result['bronze'].count():,} resources delivered")
    print("\nSilver (valid records):")
    for name in ft.SILVER_TABLES:
        print(f"  {name:28s} {silver[name].count():>7,}")
    print("\nQuarantine:")
    result["quarantine_summary"].orderBy("resource_type", "rule").show(truncate=False)
    print("De-identified tables:")
    for name, df in deid.items():
        print(f"  {name:28s} {df.count():>7,}")
    print("\nPrivacy risk (k-anonymity on age, gender and ZIP3):")
    result["privacy_summary"].orderBy("level").show(truncate=False)
    print("Data quality checks:")
    result["dq"].show(truncate=False)

    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    tables = {**{f"deidentified_{k}": v for k, v in deid.items()},
              "dq_results": result["dq"], "privacy_risk_summary": result["privacy_summary"],
              "privacy_equivalence_classes": result["privacy_classes"], "dq_completeness": result["completeness"],
              "quarantine_summary": result["quarantine_summary"], "deid_audit_log": result["audit_log"]}
    for name, df in tables.items():
        df.toPandas().to_csv(out / f"{name}.csv", index=False)
    print(f"Saved {len(tables)} tables to {out}/")
    spark.stop()


if __name__ == "__main__":
    main()
