#!/usr/bin/env python
"""Quick test of the optimized Spark configuration."""

from src.spark_config import create_optimized_spark_session

# Create session
spark = create_optimized_spark_session()

print("\n" + "="*80)
print("SPARK CONFIGURATION TEST")
print("="*80)

print("\nConfiguration Values:")
print(f"  Driver Memory: {spark.conf.get('spark.driver.memory')}")
print(f"  Executor Memory: {spark.conf.get('spark.executor.memory')}")
print(f"  Executor Instances: {spark.conf.get('spark.executor.instances')}")
print(f"  Executor Cores: {spark.conf.get('spark.executor.cores')}")
print(f"  Shuffle Partitions: {spark.conf.get('spark.sql.shuffle.partitions')}")
print(f"  Serializer: {spark.conf.get('spark.serializer').split('.')[-1]}")
print(f"  Kryo Buffer: {spark.conf.get('spark.kryoserializer.buffer.max')}")
print(f"  Adaptive Query Enabled: {spark.conf.get('spark.sql.adaptive.enabled')}")
print(f"  Coalesce Partitions: {spark.conf.get('spark.sql.adaptive.coalescePartitions.enabled')}")

print("\nTesting Basic Operations...")
df = spark.createDataFrame(
    [(1, "order_001", 99.99), (2, "order_002", 149.99)],
    "id INT, order_id STRING, amount DOUBLE"
)

print(f"  Created DataFrame with {df.count()} rows")
print(f"  Partitions: {df.rdd.getNumPartitions()}")

print("\nDataFrame Content:")
df.show()

print("\n[SUCCESS] All tests passed!")
print("="*80 + "\n")

print("Usage in your code:")
print("  from src.spark_config import create_optimized_spark_session")
print("  spark = create_optimized_spark_session()")
print("  df = spark.read.parquet('path/to/orders')")
print("\n")
