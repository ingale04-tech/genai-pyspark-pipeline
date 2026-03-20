import gc
import os
import sys
import time
import tracemalloc
from datetime import datetime, timedelta

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.orc as orc


def generate_dataframe(n_rows: int = 500_000) -> pd.DataFrame:
    np.random.seed(42)
    ids = np.arange(1, n_rows + 1)
    names = np.random.choice(
        [
            "Olivia",
            "Liam",
            "Emma",
            "Noah",
            "Ava",
            "Ethan",
            "Sophia",
            "Mason",
            "Isabella",
            "Logan",
            "Mia",
            "Lucas",
            "Amelia",
            "Jackson",
            "Harper",
        ],
        size=n_rows,
    )
    domains = np.random.choice(["example.com", "mail.com", "demo.org", "test.net"], size=n_rows)
    emails = [f"user{i}@{d}" for i, d in zip(ids, domains)]
    amounts = np.round(np.random.uniform(10.0, 1000.0, size=n_rows), 2)
    start_date = datetime(2020, 1, 1)
    dates = [start_date + timedelta(seconds=int(x)) for x in np.random.uniform(0, 3 * 365 * 24 * 3600, size=n_rows)]
    categories = np.random.choice(["A", "B", "C", "D", "E"], size=n_rows)

    return pd.DataFrame(
        {
            "id": ids,
            "name": names,
            "email": emails,
            "amount": amounts,
            "date": dates,
            "category": categories,
        }
    )


def measure_write_read(
    df: pd.DataFrame,
    path: str,
    write_func,
    read_func,
    keep_read_result: bool = False,
):
    # Write
    gc.collect()
    tracemalloc.stop()
    tracemalloc.start()
    start_proc_write = time.process_time()
    start_write = time.perf_counter()
    write_func(df, path)
    write_time = time.perf_counter() - start_write
    write_cpu = time.process_time() - start_proc_write
    _, write_peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()

    # Read
    gc.collect()
    tracemalloc.start()
    start_proc_read = time.process_time()
    start_read = time.perf_counter()
    read_df = read_func(path)
    read_time = time.perf_counter() - start_read
    read_cpu = time.process_time() - start_proc_read
    _, read_peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()

    if not keep_read_result:
        del read_df

    return {
        "write_time_s": write_time,
        "read_time_s": read_time,
        "write_peak_mem_mb": write_peak / (1024**2),
        "read_peak_mem_mb": read_peak / (1024**2),
        "write_cpu_s": write_cpu,
        "read_cpu_s": read_cpu,
    }


def format_pct(value: float) -> str:
    return f"{value:+.1f}%"


def main():
    OUT_DIR = "bench_output"
    os.makedirs(OUT_DIR, exist_ok=True)

    # Fix timezone issue on Windows for ORC
    if sys.platform == "win32" and "TZDIR" not in os.environ:
        import pytz
        os_tzdir = os.path.join(os.path.dirname(pytz.__file__), "zoneinfo")
        os.environ["TZDIR"] = os_tzdir

    print("Generating DataFrame with 500,000 rows...")
    df = generate_dataframe(500_000)
    print(f"DataFrame rows: {len(df):,}")

    # Define a pyarrow schema to avoid timezone issues on Windows with ORC
    # and to ensure type consistency.
    pyarrow_schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("name", pa.string()),
            pa.field("email", pa.string()),
            pa.field("amount", pa.float64()),
            pa.field("date", pa.timestamp("ns")),
            pa.field("category", pa.string()),
        ]
    )

    format_specs = {
        "csv": {
            "path": os.path.join(OUT_DIR, "data.csv"),
            "write": lambda d, p: d.to_csv(p, index=False),
            "read": lambda p: pd.read_csv(p),
            "enabled": True,
        },
        "xlsx": {
            "path": os.path.join(OUT_DIR, "data.xlsx"),
            "write": lambda d, p: d.to_excel(p, index=False, engine="openpyxl"),
            "read": lambda p: pd.read_excel(p, engine="openpyxl"),
            "enabled": False,  # XLSX is too slow for 500K+ rows
            "reason": "XLSX format is inefficient for large datasets (500K+ rows)"
        },
        "parquet": {
            "path": os.path.join(OUT_DIR, "data.parquet"),
            "write": lambda d, p: d.to_parquet(p, index=False, engine="pyarrow"),
            "read": lambda p: pd.read_parquet(p, engine="pyarrow"),
            "enabled": True,
        },
        "orc": {
            "path": os.path.join(OUT_DIR, "data.orc"),
            "write": lambda d, p: orc.write_table(pa.Table.from_pandas(d, schema=pyarrow_schema), p),
            "read": lambda p: orc.ORCFile(p).read().to_pandas(),
            "enabled": True,
        },
        "feather": {
            "path": os.path.join(OUT_DIR, "data.feather"),
            "write": lambda d, p: d.to_feather(p),
            "read": lambda p: pd.read_feather(p),
            "enabled": True,
        },
    }

    rows = []
    for key, spec in format_specs.items():
        if not spec.get("enabled", True):
            reason = spec.get("reason", "Disabled")
            print(f"\nSkipping {key.upper()}: {reason}")
            continue
        
        print(f"\nBenchmarking {key.upper()}...")
        try:
            metrics = measure_write_read(df, spec["path"], spec["write"], spec["read"])
            file_size_mb = os.path.getsize(spec["path"]) / (1024 * 1024)
            total_cpu = metrics["write_cpu_s"] + metrics["read_cpu_s"]
            total_energy_wh = total_cpu * 65.0 / 3600.0

            rows.append(
                {
                    "format": key.upper(),
                    "file_size_mb": file_size_mb,
                    "write_time_s": metrics["write_time_s"],
                    "read_time_s": metrics["read_time_s"],
                    "peak_memory_mb": max(metrics["write_peak_mem_mb"], metrics["read_peak_mem_mb"]),
                    "cpu_time_s": total_cpu,
                    "energy_wh": total_energy_wh,
                }
            )
            print(f"{key.upper()} done: size {file_size_mb:.2f} MB | write {metrics['write_time_s']:.3f}s | read {metrics['read_time_s']:.3f}s")
        except Exception as e:
            print(f"Skipped {key.upper()} due to error: {e}")

    result_df = pd.DataFrame(rows)
    baseline = result_df[result_df["format"] == "CSV"].iloc[0]

    result_df["size_vs_csv_pct"] = (baseline["file_size_mb"] - result_df["file_size_mb"]) / baseline["file_size_mb"] * 100
    result_df["write_vs_csv_pct"] = (baseline["write_time_s"] - result_df["write_time_s"]) / baseline["write_time_s"] * 100
    result_df["read_vs_csv_pct"] = (baseline["read_time_s"] - result_df["read_time_s"]) / baseline["read_time_s"] * 100
    result_df["cpu_vs_csv_pct"] = (baseline["cpu_time_s"] - result_df["cpu_time_s"]) / baseline["cpu_time_s"] * 100
    result_df["energy_vs_csv_pct"] = (baseline["energy_wh"] - result_df["energy_wh"]) / baseline["energy_wh"] * 100

    display_cols = [
        "format",
        "file_size_mb",
        "write_time_s",
        "read_time_s",
        "peak_memory_mb",
        "cpu_time_s",
        "energy_wh",
        "size_vs_csv_pct",
        "write_vs_csv_pct",
        "read_vs_csv_pct",
        "cpu_vs_csv_pct",
        "energy_vs_csv_pct",
    ]

    print("\n=== Benchmark Comparison Table ===")
    print(
        "format | size(MB) | write(s) | read(s) | peak_mem(MB) | cpu(s) | energy(Wh) | size vs CSV | write vs CSV | read vs CSV | cpu vs CSV | energy vs CSV"
    )
    for _, row in result_df[display_cols].iterrows():
        print(
            f"{row['format']:<7}| {row['file_size_mb']:>9.2f} | {row['write_time_s']:>8.3f} | {row['read_time_s']:>7.3f} | {row['peak_memory_mb']:>12.2f} | {row['cpu_time_s']:>6.3f} | {row['energy_wh']:>8.3f} | {format_pct(row['size_vs_csv_pct']):>10} | {format_pct(row['write_vs_csv_pct']):>11} | {format_pct(row['read_vs_csv_pct']):>10} | {format_pct(row['cpu_vs_csv_pct']):>9} | {format_pct(row['energy_vs_csv_pct']):>12}"
        )

    print("\nBenchmark completed. Files written to:")
    for p in os.listdir(OUT_DIR):
        print(f" - {os.path.join(OUT_DIR, p)}")


if __name__ == "__main__":
    main()
