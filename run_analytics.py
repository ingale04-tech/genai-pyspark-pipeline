import time
import logging
from src.spark_analytics import SalesAnalytics
from src.config import RAW_DATA_DIR

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

def main():
    # Initialize Analytics (creates Spark Session)
    analytics = SalesAnalytics()
    
    try:
        logger.info("Starting analytics pipeline...")
        
        # Load Data
        # Using time.time() to measure execution duration
        start_load = time.time()
        
        orders_path = str(RAW_DATA_DIR / "orders.parquet")
        products_path = str(RAW_DATA_DIR / "products.parquet")
        customers_path = str(RAW_DATA_DIR / "customers.parquet")
        
        orders_df = analytics.load_parquet(orders_path)
        products_df = analytics.load_parquet(products_path)
        customers_df = analytics.load_parquet(customers_path)
        
        load_time = time.time() - start_load
        print(f"Data Loading Time: {load_time:.4f} seconds\n")

        # 1. Top Customers
        print("--- Top Customers by Revenue ---")
        start_time = time.time()
        # Note: Since Spark is lazy, we include the .show() action in the timing
        top_customers = analytics.top_customers_by_revenue(orders_df, products_df)
        top_customers.show(truncate=False)
        print(f"Execution Time: {time.time() - start_time:.4f} seconds\n")

        # 2. Sales by Category
        print("--- Sales by Category ---")
        start_time = time.time()
        category_sales = analytics.sales_by_category(orders_df, products_df)
        category_sales.show(truncate=False)
        print(f"Execution Time: {time.time() - start_time:.4f} seconds\n")

        # 3. Monthly Trends
        print("--- Monthly Revenue Trends ---")
        start_time = time.time()
        trends = analytics.monthly_trends(orders_df, products_df)
        trends.show(truncate=False)
        print(f"Execution Time: {time.time() - start_time:.4f} seconds\n")

    finally:
        analytics.stop()

if __name__ == "__main__":
    main()