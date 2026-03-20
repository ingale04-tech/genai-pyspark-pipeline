import logging
import sys
from pyspark.sql import SparkSession, DataFrame, Window
import pyspark.sql.functions as F
from src.config import RAW_DATA_DIR

logger = logging.getLogger(__name__)

class SalesAnalytics:
    """
    PySpark analytics class for processing e-commerce sales data.
    """

    def __init__(self):
        self.spark = self.create_spark_session()

    def create_spark_session(self) -> SparkSession:
        """
        Configure Spark with 4GB memory, adaptive query execution enabled,
        Configure Spark with 12GB memory, adaptive query execution enabled,
        and Kryo serialization for better performance.
        """
        return SparkSession.builder \
            .appName("SalesAnalytics") \
            .master("local[*]") \
            .config("spark.driver.memory", "4g") \
            .config("spark.driver.memory", "12g") \
            .config("spark.sql.shuffle.partitions", "20") \
            .config("spark.sql.adaptive.enabled", "true") \
            .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
            .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
            .getOrCreate()

    def load_parquet(self, path: str) -> DataFrame:
        """
        Load parquet files into DataFrame.
        
        Args:
            path: Absolute path to the parquet file.
        """
        logger.info(f"Loading parquet from: {path}")
        return self.spark.read.parquet(path)

    def top_customers_by_revenue(self, orders_df: DataFrame, products_df: DataFrame, n: int = 10) -> DataFrame:
        """
        Join orders with products, calculate total spend per customer, return top N.
        """
        joined_df = orders_df.join(products_df, "product_id")
        
        return joined_df.groupBy("customer_id") \
            .agg(F.round(F.sum(F.col("quantity") * F.col("price")), 2).alias("total_spent")) \
            .orderBy(F.desc("total_spent")) \
            .limit(n)

    def sales_by_category(self, orders_df: DataFrame, products_df: DataFrame) -> DataFrame:
        """
        Group by product category, sum revenue and units sold.
        """
        joined_df = orders_df.join(products_df, "product_id")
        revenue_df = joined_df.withColumn("revenue", F.col("quantity") * F.col("price"))
        
        return revenue_df.groupBy("category") \
            .agg(
                F.round(F.sum("revenue"), 2).alias("total_revenue"),
                F.sum("quantity").alias("total_units_sold")
            ) \
            .orderBy(F.desc("total_revenue"))

    def monthly_trends(self, orders_df: DataFrame, products_df: DataFrame) -> DataFrame:
        """
        Calculate month-over-month revenue growth percentage.
        """
        joined_df = orders_df.join(products_df, "product_id")
        
        # Calculate daily revenue then aggregate to month
        monthly_revenue = joined_df.withColumn("revenue", F.col("quantity") * F.col("price")) \
            .withColumn("month", F.trunc("order_date", "month")) \
            .groupBy("month") \
            .agg(F.round(F.sum("revenue"), 2).alias("monthly_revenue"))
            
        window_spec = Window.orderBy("month")
        
        return monthly_revenue.withColumn("prev_month_revenue", F.lag("monthly_revenue").over(window_spec)) \
            .withColumn("growth_pct", 
                F.round(
                    (F.col("monthly_revenue") - F.col("prev_month_revenue")) / F.col("prev_month_revenue") * 100, 
                    2
                )
            ) \
            .select("month", "monthly_revenue", "growth_pct") \
            .orderBy("month")

    def stop(self):
        """Stop the Spark session."""
        self.spark.stop()

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    analytics = SalesAnalytics()
    
    try:
        # Load Parquet Data
        orders_path = str(RAW_DATA_DIR / "orders.parquet")
        products_path = str(RAW_DATA_DIR / "products.parquet")
        
        orders_df = analytics.load_parquet(orders_path)
        products_df = analytics.load_parquet(products_path)
        
        print("Top 10 Customers by Revenue:")
        analytics.top_customers_by_revenue(orders_df, products_df).show(truncate=False)
        
        print("Sales by Category:")
        analytics.sales_by_category(orders_df, products_df).show(truncate=False)
        
        print("Monthly Revenue Trends:")
        analytics.monthly_trends(orders_df, products_df).show(truncate=False)
        
    finally:
        analytics.stop()