# File Format Benchmark Results

## Overview
Benchmarked 5 file formats (CSV, Parquet, ORC, Feather, and XLSX) with **500,000 rows** containing:
- `id`: Sequential integer
- `name`: Random names
- `email`: Random email addresses
- `amount`: Random float values (10-1000)
- `date`: Random dates
- `category`: Random categories (A-E)

## Key Metrics Measured
- **File Size (MB)**
- **Write Time (seconds)**
- **Read Time (seconds)**
- **Peak Memory Usage (MB)** - using `tracemalloc`
- **CPU Time (seconds)** - using `time.process_time()`
- **Estimated Energy (Wh)** - calculated as: `(CPU_time × 65W TDP) / 3600`

## Results Summary

| Format   | File Size | Write Time | Read Time | Peak Memory | Total CPU | Energy  | vs CSV   |
|----------|-----------|------------|-----------|-------------|-----------|---------|----------|
| CSV      | 30.16 MB  | 10.319s    | 1.121s    | 100.53 MB   | 10.984s   | 0.198 Wh | Baseline |
| Parquet  | 10.65 MB  | 0.186s     | 0.047s    | 11.31 MB    | 0.266s    | 0.005 Wh | 64.7% ↓  |
| ORC      | 18.65 MB  | 0.156s     | 0.043s    | 0.05 MB     | 0.188s    | 0.003 Wh | 38.2% ↓  |
| Feather  | 17.36 MB  | 0.034s     | 0.022s    | 2.41 MB     | 0.188s    | 0.003 Wh | 42.4% ↓  |
| XLSX     | —         | —          | —         | —           | —         | —       | Skipped* |

*XLSX was skipped as it's inefficient for very large datasets (500K+ rows)

## Percentage Improvement vs CSV

| Metric                | Parquet | ORC    | Feather |
|-----------------------|---------|--------|---------|
| **File Size**         | 64.7% ↓ | 38.2% ↓| 42.4% ↓ |
| **Write Time**        | 98.2% ↓ | 98.5% ↓| 99.7% ↓ |
| **Read Time**         | 95.8% ↓ | 96.1% ↓| 98.1% ↓ |
| **CPU Time**          | 97.6% ↓ | 98.3% ↓| 98.3% ↓ |
| **Energy Consumption**| 97.6% ↓ | 98.3% ↓| 98.3% ↓ |

## Key Findings

1. **Feather** is the fastest format
   - 99.7% faster write performance
   - 98.1% faster read performance
   - Lowest energy consumption

2. **Parquet** offers best compression
   - 64.7% file size reduction vs CSV
   - Excellent read/write performance
   - Great balance of speed and compression

3. **ORC** provides good compression with best memory efficiency
   - 38.2% file size reduction
   - Uses minimal memory during operations
   - Fast read/write performance

4. **CSV** is the baseline
   - Human-readable format
   - Largest file size and slowest performance
   - High memory usage and energy consumption

## Energy Consumption Analysis

Based on 65W CPU TDP:
- **CSV**: 0.198 Wh - Baseline
- **Parquet**: 0.005 Wh (97.6% reduction)
- **ORC**: 0.003 Wh (98.3% reduction)
- **Feather**: 0.003 Wh (98.3% reduction)

**Recommendation**: For large-scale data processing, binary formats like Parquet, ORC, or Feather are vastly superior to CSV in terms of:
- Storage efficiency
- Processing speed
- Energy consumption
- Memory usage

## Environment Details
- **Dataset Size**: 500,000 rows × 6 columns
- **Total Memory Usage**: ~100 MB (CSV)
- **CPU TDP**: 65W
- **Formats Tested**: CSV, Parquet (PyArrow), ORC, Feather
- **Libraries Used**: pandas, pyarrow, tracemalloc, time

## Output Files
All benchmark files are saved in `bench_output/`:
- `data.csv` - 30.16 MB
- `data.parquet` - 10.65 MB
- `data.orc` - 18.65 MB
- `data.feather` - 17.36 MB
