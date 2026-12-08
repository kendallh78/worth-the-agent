"""Profile a Backblaze quarterly ZIP without extracting daily CSVs."""

import argparse
import hashlib
import io
import json
import re
from collections import Counter
from datetime import date, timedelta
from pathlib import Path, PurePosixPath
from zipfile import ZipFile

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as csv

COLUMNS = {
    "date": pa.date32(),
    "serial_number": pa.string(),
    "model": pa.string(),
    "failure": pa.int8(),
}


def profile(archive, holdout_start):
    daily = []
    schemas = set()
    failure_drives = set()
    failure_models = Counter()
    with ZipFile(archive) as source:
        members = sorted(
            (entry for entry in source.infolist()
             if re.fullmatch(r"\d{4}-\d{2}-\d{2}\.csv", PurePosixPath(entry.filename).name)
             and "__MACOSX" not in PurePosixPath(entry.filename).parts),
            key=lambda entry: PurePosixPath(entry.filename).name,
        )
        dates = [date.fromisoformat(PurePosixPath(entry.filename).stem) for entry in members]
        if not dates or dates != [dates[0] + timedelta(days=i) for i in range(len(dates))]:
            raise ValueError("Expected unique, consecutive daily CSVs in the quarterly archive.")
        options = csv.ConvertOptions(include_columns=list(COLUMNS), column_types=COLUMNS)
        for member, snapshot in zip(members, dates):
            with source.open(member) as raw:
                stream = io.BufferedReader(raw)
                schemas.add(tuple(stream.peek().splitlines()[0].decode("utf-8-sig").split(",")))
                table = csv.read_csv(stream, convert_options=options)
            date_ok = pc.all(pc.equal(table["date"], pa.scalar(snapshot))).as_py()
            if table["date"].null_count or not date_ok:
                raise ValueError(f"Rows do not match snapshot date {snapshot}.")
            failure = table["failure"]
            if failure.null_count or not pc.all(pc.is_in(failure, value_set=pa.array([0, 1], type=pa.int8()))).as_py():
                raise ValueError(f"Unexpected failure flag on {snapshot}.")
            flagged = table.filter(pc.equal(failure, 1))
            failure_drives.update(zip(flagged["model"].to_pylist(), flagged["serial_number"].to_pylist()))
            failure_models.update(flagged["model"].to_pylist())
            daily.append({"date": snapshot.isoformat(), "rows": table.num_rows,
                          "observed_failures": flagged.num_rows})

    last_cutoff = dates[-1] - timedelta(days=7)
    if not dates[0] < holdout_start <= last_cutoff:
        raise ValueError("Holdout start must be inside the archive and permit seven days of follow-up.")
    failures = sum(day["observed_failures"] for day in daily)
    with archive.open("rb") as raw:
        digest = hashlib.file_digest(raw, "sha256").hexdigest()
    return {
        "source": "Backblaze Drive Stats",
        "archive": archive.name,
        "sha256": digest,
        "archive_bytes": archive.stat().st_size,
        "first_snapshot": dates[0].isoformat(),
        "last_snapshot": dates[-1].isoformat(),
        "daily_files": len(daily),
        "distinct_csv_headers": len(schemas),
        "csv_columns": sorted(set.intersection(*(set(header) for header in schemas))),
        "rows": sum(day["rows"] for day in daily),
        "observed_failure_rows": failures,
        "distinct_model_serial_pairs_with_failures": len(failure_drives),
        "failures_before_holdout_start": sum(
            day["observed_failures"] for day in daily if date.fromisoformat(day["date"]) < holdout_start),
        "failures_in_potential_holdout_outcome_window": sum(
            day["observed_failures"] for day in daily if date.fromisoformat(day["date"]) > holdout_start),
        "holdout_first_prediction_cutoff": holdout_start.isoformat(),
        "holdout_last_prediction_cutoff": last_cutoff.isoformat(),
        "latest_training_prediction_cutoff": (holdout_start - timedelta(days=8)).isoformat(),
        "failure_rows_by_model": dict(failure_models.most_common()),
        "daily": daily,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    parser.add_argument("--holdout-start", type=date.fromisoformat, required=True)
    args = parser.parse_args()
    print(json.dumps(profile(args.archive, args.holdout_start), indent=2))
