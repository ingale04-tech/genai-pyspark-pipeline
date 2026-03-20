# Optimized PySpark Configuration Guide

## Quick Start

Copy and paste this into your code:

```python
from pyspark.sql import SparkSession

spark = (SparkSession
    .builder
    # Memory Configuration
    .config("spark.driver.memory", "6g")
    .config("spark.executor.memory", "12g")
    .config("spark.executor.instances", "3")
    .config("spark.executor.cores", "4")
    .config("spark.executor.memoryOverhead", "1024mb")
    
    # Serialization (Fast)
    .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
    .config("spark.kryoserializer.buffer.max", "512m")
    
    # Shuffle & Partitioning
    .config("spark.sql.shuffle.partitions", "24")
    .config("spark.default.parallelism", "24")
    .config("spark.sql.files.maxPartitionBytes", "128mb")
    
    # Adaptive Query Execution (Auto-optimization)
    .config("spark.sql.adaptive.enabled", "true")
    .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
    .config("spark.sql.adaptive.advisoryPartitionSizeInBytes", "100mb")
    .config("spark.sql.adaptive.skewJoin.enabled", "true")
    .config("spark.sql.adaptive.skewJoin.skewedPartitionFactor", "1.5")
    
    # Join Optimization
    .config("spark.sql.autoBroadcastJoinThreshold", "50mb")
    
    # Memory Management
    .config("spark.memory.fraction", "0.6")
    .config("spark.memory.storageFraction", "0.5")
    
    # I/O Settings
    .config("spark.rdd.compress", "true")
    .config("spark.io.compression.codec", "snappy")
    
    .appName("EcommerceAnalytics")
    .master("local[*]")
    .getOrCreate()
)

# Use it!
df = spark.read.parquet("orders")
result = df.groupBy("customer_id").count()
```

## Configuration Explained for 24GB / 10 Cores / 1M Orders

### Memory Settings

| Config | Value | Explanation |
|--------|-------|-----------|
| `spark.driver.memory` | **6g** | Driver process gets 6GB (25% of 24GB). Used for metadata, shuffle results, results collection. |
| `spark.executor.memory` | **12g** | Each executor gets 12GB for processing data and storing partitions. |
| `spark.executor.instances` | **3** | 3 executors total (10 cores / 4 cores per executor = 2.5, rounded up) |
| `spark.executor.cores` | **4** | 4 cores per executor reduces memory overhead vs 1 executor with 10 cores |
| `spark.executor.memoryOverhead` | **1024mb** | 1GB reserved for JVM overhead, OS memory, etc. |

**Total Resources:**
- Driver: 6GB + 1GB overhead = 7GB
- Executors: 12GB × 3 + 1GB × 3 = 39GB
- **Total: ~46GB** (fits within your system with headroom)

### Serialization: Kryo (10-100x Faster)

| Config | Value | Impact |
|--------|-------|--------|
| `spark.serializer` | **KryoSerializer** | Replaces slow Java serializer. Much faster for shuffle ops. |
| `spark.kryoserializer.buffer.max` | **512m** | Large buffer size = fewer reallocations for big objects |

**Why it matters for e-commerce:**
- GroupBy customer → serializes millions of records → Kryo is 50-100x faster
- Joins → serialize shuffle data → 30-40% smaller, faster I/O

### Shuffle & Partitioning

| Config | Value | Formula |
|--------|-------|---------|
| `spark.sql.shuffle.partitions` | **24** | (executor.cores × instances) × 2 = (4 × 3) × 2 = 24 |
| `spark.default.parallelism` | **24** | Match shuffle.partitions for consistency |

**For 1M orders:**
- 1,000,000 rows ÷ 24 partitions = ~41,667 orders per partition
- Too few partitions: data skew, OOM errors
- Too many partitions: task overhead, slow performance
- 24 is optimal for this hardware

**Recommended adjustments:**
```
If memory errors:           spark.sql.shuffle.partitions = 48
If too slow (underutilized): spark.sql.shuffle.partitions = 12
If handling 10M+ orders:     spark.sql.shuffle.partitions = 50-100
```

### Adaptive Query Execution (AQE) - Auto Optimization

| Config | Value | What It Does |
|--------|-------|------------|
| `spark.sql.adaptive.enabled` | **true** | Spark automatically optimizes the query plan at runtime |
| `spark.sql.adaptive.coalescePartitions.enabled` | **true** | Merges small partitions to reduce task overhead |
| `spark.sql.adaptive.advisoryPartitionSizeInBytes` | **100mb** | Target size for merged partitions |
| `spark.sql.adaptive.skewJoin.enabled` | **true** | Detects and fixes skewed joins (e.g., popular products) |

**Real-world impact:**
```
Example: GroupBy popular_products
Without AQE: partition 1 gets 5M orders, partition 2 gets 1k orders → OOM
With AQE:   automatically splits large partition, rebalances load
```

### Join Optimization

| Config | Value | Rationale |
|--------|-------|-----------|
| `spark.sql.autoBroadcastJoinThreshold` | **50mb** | Tables under 50MB broadcast to all executors instead of shuffle join |

**E-commerce example:**
```python
# Products table: 100 products × ~500KB = ~50MB
products = spark.read.parquet("products_dim")
orders = spark.read.parquet("orders")  # 1M orders

# Automatically broadcast products (no shuffle needed)
result = orders.join(products, "product_id")  # FAST!
```

**Shuffle join is slow:**
- Shuffle join: Must move millions of records across executors
- Broadcast join: Send 50MB to each executor (network is fast for this)
- Speed difference: 10-100x faster for dimension table joins

### Memory Management

| Config | Value | Meaning |
|--------|-------|---------|
| `spark.memory.fraction` | **0.6** | 60% of executor memory for Spark, 40% for system/JVM |
| `spark.memory.storageFraction` | **0.5** | Of Spark's 60%: 50% for caching, 50% for shuffle |

**Memory breakdown for 12GB executor:**
```
Total: 12GB (1GB overhead reserved separately)
  ├─ Spark managed: 7.2GB (60%)
  │  ├─ Cache: 3.6GB (50% of 7.2GB)
  │  └─ Shuffle: 3.6GB (50% of 7.2GB)
  └─ System/JVM: 4.8GB (40%)
```

### I/O & Compression

| Config | Value | Why |
|--------|-------|-----|
| `spark.rdd.compress` | **true** | Compress cached RDD data (saves memory, small CPU cost) |
| `spark.io.compression.codec` | **snappy** | Fast compression (good speed/compression ratio balance) |

**For cached data:**
- Uncompressed: 1GB cache uses 1GB memory
- Snappy: 1GB cache uses 250-400MB memory (25-40% smaller)

## Performance Expectations

For 1 million e-commerce orders with this configuration:

| Operation | Time | Notes |
|-----------|------|-------|
| Count all orders | < 1s | Single pass scan |
| GroupBy category | 1-3s | 24 shuffle partitions, fast aggregation |
| GroupBy customer | 2-5s | More unique values, more work per partition |
| Join with products | 2-8s | Broadcast join (products < 50MB) |
| Complex analytics | 5-20s | Multiple groupBy, joins, window functions |
| Repeated query (cached) | 50% faster | AQE + compression benefits |

## Production Scaling Guide

### For 10M Orders (10x larger):
```python
.config("spark.sql.shuffle.partitions", "50")
.config("spark.executor.instances", "5")
.config("spark.driver.memory", "8g")
```

### For 100M Orders (100x larger):
```python
.config("spark.sql.shuffle.partitions", "200")
.config("spark.executor.instances", "10")
.config("spark.driver.memory", "10g")
.config("spark.executor.memory", "16g")
.config("spark.memory.fraction", "0.8")  # More stable with larger memory
```

### On Cloud (AWS/GCP/Azure):
```python
.config("spark.dynamicAllocation.enabled", "true")
.config("spark.dynamicAllocation.minExecutors", "2")
.config("spark.dynamicAllocation.maxExecutors", "20")
.config("spark.shuffle.service.enabled", "true")

# S3/GCS optimizations
.config("spark.hadoop.fs.s3a.fast.upload", "true")
.config("spark.hadoop.fs.s3a.multipart.size", "100m")
```

## Tuning Tips

### If you see OutOfMemory errors:
```python
# Increase shuffle partitions
.config("spark.sql.shuffle.partitions", "48")  # was 24

# Reduce executor memory (use more executors)
.config("spark.executor.memory", "8g")
.config("spark.executor.instances", "5")
```

### If queries are slow:
```python
# Reduce shuffle partitions (less overhead)
.config("spark.sql.shuffle.partitions", "12")

# Increase executor memory (less spilling to disk)
.config("spark.executor.memory", "16g")
.config("spark.executor.instances", "2")

# Check if data is cached
df.cache()
df.count()  # Trigger caching
df.groupBy(...).agg(...)  # Should be much faster
```

### If shuffle is bottleneck:
```python
# Increase Kryo buffer (already set to 512m, but can go higher)
.config("spark.kryoserializer.buffer.max", "1024m")

# Ensure compression is enabled
.config("spark.rdd.compress", "true")
```

## Monitoring Your Configuration

```python
# Check actual configuration
spark.conf.get("spark.driver.memory")
spark.conf.get("spark.sql.shuffle.partitions")

# Monitor partition count and size
df.rdd.getNumPartitions()  # Should be ~24
df.rdd.mapPartitions(lambda x: [sum(1 for _ in x)]).collect()  # rows per partition

# Check memory usage
import psutil
psutil.Process().memory_info().rss / 1024 / 1024 / 1024  # GB

# Enable verbose logging
spark.sparkContext.setLogLevel("INFO")
```

## Summary Table

| Setting | Value | Target | Impact |
|---------|-------|--------|--------|
| Driver Memory | 6GB | Metadata management | OOM on collect() if too low |
| Executor Memory | 12GB × 3 | Data processing | OOM on shuffle if too low |
| Executor Cores | 4 | Parallelism | Task overhead if too high (>8) |
| Shuffle Partitions | 24 | GroupBy distribution | Skew if too low, overhead if too high |
| Serializer | Kryo | Speed | 10-100x faster than Java default |
| Adaptive Query | Enabled | Auto-tuning | 20-50% improvement without tuning |
| Broadcast Threshold | 50MB | Join optimization | 10-100x faster for dimension joins |

---

**For more information:**
- [Spark Tuning Guide](https://spark.apache.org/docs/latest/tuning.html)
- [Adaptive Query Execution](https://spark.apache.org/docs/latest/sql-performance-tuning.html#adaptive-query-execution)
- [Kryo Serialization](https://spark.apache.org/docs/latest/tuning.html#data-serialization)
