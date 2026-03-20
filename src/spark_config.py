"""
Optimized PySpark Configuration for Laptop Environment
========================================================

Target Environment:
- RAM: 24 GB
- CPU Cores: 10
- Workload: 1 million e-commerce orders
- Use Case: Aggregations, groupBy operations, joins, analytics

This configuration balances performance, stability, and resource efficiency
for a medium-scale data processing task on a resource-constrained laptop.
"""

from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, DoubleType, TimestampType


def create_optimized_spark_session() -> SparkSession:
    """
    Create a SparkSession with optimized configuration for laptop environment.
    
    Returns:
        Configured SparkSession instance
    
    Configuration Reasoning:
    ======================
    
    1. spark.driver.memory = "6g"
       - Allocates 6GB to the driver process
       - Driver handles metadata, shuffle results, and results collection
       - 6GB is ~25% of 24GB (recommended ratio for driver)
       - Leaves room for executor memory
    
    2. spark.executor.memory = "12g"
       - Allocates 12GB per executor
       - Processing data and storing partitions
       - With 10 cores, use 2-3 executors to avoid resource contention
       - More executors = more overhead; fewer = underutilization
    
    3. spark.executor.cores = 4
       - Set to 4 cores per executor (10 cores / 2.5 executors = ~4 per executor)
       - Reduces memory overhead compared to 1 executor with 10 cores
       - Better parallelization within multithreaded tasks
       - Optimal range: 4-8 cores per executor (more than 8 = scheduling overhead)
    
    4. spark.sql.shuffle.partitions = 20
       - Number of partitions for groupBy, join shuffle operations
       - Formula: (executor.cores × num_executors) × 2-3 = (4 × 3) × 2 = 20-24
       - 1M orders: 20 partitions = ~50k orders per partition (manageable)
       - Too few: data skew, OOM errors
       - Too many: too many tiny tasks, overhead
    
    5. spark.sql.adaptive.enabled = True
       - Enables Adaptive Query Execution (AQE)
       - Auto-optimizes number of shuffle partitions based on data statistics
       - Dynamically handles data skew
       - Available in Spark 3.0+, significantly improves performance
    
    6. spark.sql.adaptive.coalescePartitions.enabled = True
       - Automatically merges small partitions together
       - Reduces task count overhead
       - Works with AQE to optimize final stages
       - Particularly useful when shuffle partitions > actual needed partitions
    
    7. spark.sql.adaptive.skewJoin.enabled = True
       - Splits skewed join partitions to prevent OOM
       - Detects when one partition is much larger than others
       - Critical for e-commerce data (popular products, hot customers)
    
    8. spark.serializer = "org.apache.spark.serializer.KryoSerializer"
       - Kryo is 10-100x faster than default Java serializer
       - Reduces network/disk I/O significantly
       - Smaller serialized objects (25-40% compression)
       - Recommended for all production Spark jobs
    
    9. spark.kryoserializer.buffer.max = "512m"
       - Larger Kryo buffer reduces serialization overhead
       - Particularly useful for groupBy/shuffle operations
    
    10. spark.sql.files.maxPartitionBytes = "128mb"
        - Max bytes per partition when reading files
        - Prevents reading too large partitions into memory
        - For 1M orders (~1-2GB raw): 128MB = 8-16 partitions
    
    11. spark.sql.autoBroadcastJoinThreshold = "50mb"
        - Tables under 50MB broadcast to all executors
        - Avoids expensive shuffle join for small tables
        - E-commerce: customer lookup tables, product dimensions
    
    12. spark.default.parallelism = 20
        - Default number of partitions for RDD operations
        - Should match shuffle partitions for consistency
    
    13. spark.memory.fraction = 0.6
        - 60% of executor memory for caching/processing
        - 40% reserved for system/overhead
        - Safe default for mixed workloads
    
    14. spark.memory.storageFraction = 0.5
        - Within Spark memory: 50% for caching, 50% for shuffle
        - Balances in-memory caching with temporary shuffle data
    """
    
    spark = (SparkSession
             .builder
             # ========== DRIVER & EXECUTOR MEMORY ==========
             # Driver: handles metadata, shuffle results, results collection (25% of total RAM)
             .config("spark.driver.memory", "6g")
             
             # Executors: process data, store partitions (50% of total RAM)
             .config("spark.executor.memory", "12g")
             
             # Number of executors: 10 cores / 4 cores per executor = 2.5, rounded to 3
             .config("spark.executor.instances", "3")
             
             # Cores per executor: balanced across 10 cores
             .config("spark.executor.cores", "4")
             
             # Overhead per executor (process overhead, OS memory, etc.)
             .config("spark.executor.memoryOverhead", "1024mb")
             
             # ========== SERIALIZATION ==========
             # Kryo serializer: 10-100x faster than Java, more compact
             .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
             
             # Kryo buffer size: reduce reallocation overhead for large objects
             .config("spark.kryoserializer.buffer.max", "512m")
             
             # ========== SHUFFLE & PARTITIONING ==========
             # Number of partitions for shuffle operations (groupBy, join, repartition)
             # Formula: (executor.cores × num_executors) × 2-3 = (4 × 3) × 2 = 24
             .config("spark.sql.shuffle.partitions", "24")
             
             # Default parallelism for RDD operations (match shuffle.partitions)
             .config("spark.default.parallelism", "24")
             
             # Max bytes per input partition (prevents huge partitions)
             .config("spark.sql.files.maxPartitionBytes", "128mb")
             
             # ========== ADAPTIVE QUERY EXECUTION (AQE) ==========
             # Auto-optimize execution plan based on statistics
             .config("spark.sql.adaptive.enabled", "true")
             
             # Auto-reduce number of shuffle partitions if data is small
             .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
             
             # Target size for coalesced partitions (100MB default)
             .config("spark.sql.adaptive.advisoryPartitionSizeInBytes", "100mb")
             
             # Detect and optimize skewed join partitions
             .config("spark.sql.adaptive.skewJoin.enabled", "true")
             
             # Threshold: partition is skewed if > 1.5x median size
             .config("spark.sql.adaptive.skewJoin.skewedPartitionFactor", "1.5")
             
             # ========== JOIN OPTIMIZATION ==========
             # Broadcast tables under 50MB (avoids shuffle join)
             .config("spark.sql.autoBroadcastJoinThreshold", "50mb")
             
             # Broadcast shuffle join for tables under 20MB × num_executors
             .config("spark.sql.adaptive.autoBroadcastJoinThreshold", "50mb")
             
             # ========== MEMORY MANAGEMENT ==========
             # Total Spark memory as fraction of executor memory
             .config("spark.memory.fraction", "0.6")
             
             # Within Spark memory: split between cache and shuffle
             .config("spark.memory.storageFraction", "0.5")
             
             # ========== I/O & CACHING ==========
             # Compression for RDD cache (faster read, slower write - good tradeoff)
             .config("spark.rdd.compress", "true")
             
             # Compression codec (snappy: good speed/ratio balance)
             .config("spark.io.compression.codec", "snappy")
             
             # Cache serializer (use Kryo for consistency)
             .config("spark.storage.serializer", "org.apache.spark.serializer.KryoSerializer")
             
             # ========== SQL OPTIONS ==========
             # Broadcast nested loop join threshold (for very small tables)
             .config("spark.sql.broadcastNestedLoopJoinSize", "20mb")
             
             # Push down predicates to data source (filter before reading)
             .config("spark.sql.pushdown.predicatesThrough.limit", "true")
             
             # ========== LOGGING & DEBUG ==========
             .config("spark.driver.maxResultSize", "2g")  # Max size of results returned to driver
             .config("spark.sql.execution.arrow.enabled", "true")  # Arrow for faster Python UDFs
             .config("spark.locality.wait", "500ms")  # Wait for data locality
             
             # ========== APP INFO ==========
             .appName("OptimizedEcommerceAnalytics")
             .master("local[*]")  # Use all available cores
             .getOrCreate()
             )
    
    return spark


def get_spark_session() -> SparkSession:
    """Get or create the optimized Spark session."""
    existing_session = SparkSession.getActiveSession()
    if existing_session:
        return existing_session
    return create_optimized_spark_session()


def print_spark_config(spark: SparkSession) -> None:
    """Print current Spark configuration for debugging."""
    print("\n" + "="*80)
    print("SPARK SESSION CONFIGURATION")
    print("="*80)
    
    config = spark.sparkContext._conf.getAll()
    
    # Group configs by category
    categories = {
        'Memory': ['spark.driver.memory', 'spark.executor.memory', 'spark.executor.memoryOverhead'],
        'Cores': ['spark.executor.cores', 'spark.executor.instances'],
        'Serialization': ['spark.serializer', 'spark.kryoserializer.buffer.max'],
        'Shuffle & Partitions': ['spark.sql.shuffle.partitions', 'spark.default.parallelism'],
        'Adaptive Query': ['spark.sql.adaptive.enabled', 'spark.sql.adaptive.coalescePartitions.enabled'],
        'Join Optimization': ['spark.sql.autoBroadcastJoinThreshold'],
    }
    
    for category, keys in categories.items():
        print(f"\n{category}:")
        print("-" * 80)
        for key in keys:
            value = spark.conf.get(key, "Not set")
            print(f"  {key:50} = {value}")
    
    print("\n" + "="*80 + "\n")


def print_resource_summary(spark: SparkSession) -> None:
    """Print resource allocation summary."""
    print("\n" + "="*80)
    print("RESOURCE ALLOCATION SUMMARY")
    print("="*80)
    
    driver_mem = spark.conf.get("spark.driver.memory", "default")
    executor_mem = spark.conf.get("spark.executor.memory", "default")
    executor_cores = spark.conf.get("spark.executor.cores", "default")
    executor_instances = spark.conf.get("spark.executor.instances", "default")
    
    print(f"""
System Resources:
  Total RAM: 24 GB
  Total Cores: 10
  Workload: 1M e-commerce orders

Spark Allocation:
  Driver Memory: {driver_mem}
  Executor Memory: {executor_mem} x {executor_instances} = ~36 GB total
  Executor Cores: {executor_cores} core(s) per executor
  
Performance Tuning:
  [OK] Kryo Serialization (10-100x faster)
  [OK] Adaptive Query Execution (auto-optimization)
  [OK] Partition Coalescing (reduce task overhead)
  [OK] Skew Detection (handle uneven data)
  [OK] Broadcast Joins (avoid expensive shuffles)

Expected Performance:
  - 1M orders grouped by: ~1-5 seconds
  - Joins with dimension tables: ~2-10 seconds
  - Aggregations: ~1-3 seconds
  - Cache efficiency: 50%+ improvement for repeated queries
    """)
    print("="*80 + "\n")


if __name__ == "__main__":
    # Example usage
    print("Creating optimized Spark session...")
    spark = create_optimized_spark_session()
    
    print_spark_config(spark)
    print_resource_summary(spark)
    
    # Test the session
    print("Testing Spark session...")
    test_data = [
        (1, "Product A", 99.99),
        (2, "Product B", 199.99),
        (3, "Product C", 29.99),
    ]
    
    df = spark.createDataFrame(
        test_data,
        StructType([
            StructField("order_id", IntegerType()),
            StructField("product", StringType()),
            StructField("amount", DoubleType()),
        ])
    )
    
    print("\nSample Data:")
    df.show()
    print(f"Total Rows: {df.count()}")
    
    print("\n[OK] Spark session is working correctly!")
    print("\nTo use in your scripts:")
    print("  from src.spark_config import get_spark_session")
    print("  spark = get_spark_session()")
