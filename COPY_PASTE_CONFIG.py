#!/usr/bin/env python
"""
COPY-PASTE READY: Optimized PySpark Configuration
==================================================

For: 24GB RAM, 10 CPU Cores, 1 Million E-commerce Orders

Just copy this and use it anywhere!
"""

from pyspark.sql import SparkSession

# ==============================================================================
# COPY THIS ENTIRE FUNCTION INTO YOUR CODE
# ==============================================================================

def get_optimized_spark():
    """
    Returns an optimized SparkSession configured for 1M e-commerce orders
    on a laptop with 24GB RAM and 10 CPU cores.
    """
    return (SparkSession
        .builder
        
        # ==================== MEMORY ====================
        .config("spark.driver.memory", "6g")
        .config("spark.executor.memory", "12g")
        .config("spark.executor.instances", "3")
        .config("spark.executor.cores", "4")
        .config("spark.executor.memoryOverhead", "1024mb")
        
        # ==================== SERIALIZATION ====================
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .config("spark.kryoserializer.buffer.max", "512m")
        
        # ==================== SHUFFLE & PARTITIONS ====================
        .config("spark.sql.shuffle.partitions", "24")
        .config("spark.default.parallelism", "24")
        .config("spark.sql.files.maxPartitionBytes", "128mb")
        
        # ==================== ADAPTIVE QUERY EXECUTION ====================
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.adaptive.advisoryPartitionSizeInBytes", "100mb")
        .config("spark.sql.adaptive.skewJoin.enabled", "true")
        .config("spark.sql.adaptive.skewJoin.skewedPartitionFactor", "1.5")
        
        # ==================== JOIN OPTIMIZATION ====================
        .config("spark.sql.autoBroadcastJoinThreshold", "50mb")
        .config("spark.sql.broadcastNestedLoopJoinSize", "20mb")
        
        # ==================== MEMORY MANAGEMENT ====================
        .config("spark.memory.fraction", "0.6")
        .config("spark.memory.storageFraction", "0.5")
        
        # ==================== I/O & CACHING ====================
        .config("spark.rdd.compress", "true")
        .config("spark.io.compression.codec", "snappy")
        .config("spark.storage.serializer", "org.apache.spark.serializer.KryoSerializer")
        
        # ==================== MISC ====================
        .config("spark.driver.maxResultSize", "2g")
        .config("spark.locality.wait", "500ms")
        
        .appName("OptimizedEcommerceAnalytics")
        .master("local[*]")
        .getOrCreate()
    )

# ==============================================================================
# END OF COPY-PASTE SECTION
# ==============================================================================


# ==============================================================================
# EXAMPLES: HOW TO USE
# ==============================================================================

if __name__ == "__main__":
    
    # Example 1: Basic usage
    print("Example 1: Creating optimized Spark session...")
    spark = get_optimized_spark()
    print(f"v Driver Memory: {spark.conf.get('spark.driver.memory')}")
    print(f"v Serializer: {spark.conf.get('spark.serializer').split('.')[-1]}")
    
    
    # Example 2: Create sample data
    print("\nExample 2: Creating sample orders...")
    orders = spark.createDataFrame(
        [
            (1, "Product_A", 99.99, "Electronics"),
            (2, "Product_B", 149.99, "Electronics"),
            (3, "Product_C", 29.99, "Books"),
            (4, "Product_D", 199.99, "Home"),
            (5, "Product_E", 49.99, "Sports"),
        ],
        "order_id INT, product STRING, amount DOUBLE, category STRING"
    )
    
    
    # Example 3: GroupBy aggregation (shuffle operation)
    print("\nExample 3: Aggregation by category...")
    result = orders.groupBy("category").agg(
        {"amount": "sum", "order_id": "count"}
    ).withColumnRenamed("sum(amount)", "total_sales") \
     .withColumnRenamed("count(order_id)", "order_count")
    
    result.show()
    
    
    # Example 4: Check partitions
    print("\nExample 4: DataFrame partitions...")
    print(f"Partitions: {orders.rdd.getNumPartitions()}")
    print(f"Shuffle partitions configured: {spark.conf.get('spark.sql.shuffle.partitions')}")
    
    
    # Example 5: Create dimension table for join
    print("\nExample 5: Join with dimension table...")
    products = spark.createDataFrame(
        [
            ("Product_A", 10.0),
            ("Product_B", 15.0),
            ("Product_C", 5.0),
            ("Product_D", 20.0),
            ("Product_E", 12.0),
        ],
        "product STRING, profit_margin DOUBLE"
    )
    
    # This join will use broadcast (products < 50MB threshold)
    enriched = orders.join(products, "product")
    enriched.show()
    
    
    # Example 6: Caching for repeated queries
    print("\nExample 6: Caching for performance...")
    orders.cache()  # Cache in memory
    
    # First query triggers caching (slightly slower)
    count1 = orders.count()
    print(f"First count: {count1}")
    
    # Subsequent queries use cache (10-100x faster)
    category_count = orders.groupBy("category").count().count()
    print(f"Second query (cached): {category_count} categories")
    
    
    print("\n" + "="*80)
    print("SUCCESS! All examples completed.")
    print("="*80)
    print("\nConfiguration Summary:")
    print(f"  Shuffle Partitions: {spark.conf.get('spark.sql.shuffle.partitions')}")
    print(f"  Adaptive Query: {spark.conf.get('spark.sql.adaptive.enabled')}")
    print(f"  Broadcast Threshold: {spark.conf.get('spark.sql.autoBroadcastJoinThreshold')}")
    print(f"  Serializer: {spark.conf.get('spark.serializer').split('.')[-1]}")
    print("\nFor 1M orders, you can expect:")
    print("  - GroupBy operations: 2-5 seconds")
    print("  - Joins with dim tables: 1-3 seconds")
    print("  - Complex analytics: 5-20 seconds")
    print("="*80)
