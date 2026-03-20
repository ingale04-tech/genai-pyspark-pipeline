import logging
import os
import sys
import time
from src import config
from src.data_generator import SyntheticDataGenerator

# Setup logging
logger = logging.getLogger(__name__)

def main():
    start_time = time.time()
    
    try:
        logger.info("Initializing Synthetic Data Generator...")
        generator = SyntheticDataGenerator()

        # 1. Generate Data
        logger.info("Generating customers...")
        customers_df = generator.generate_customers(100_000)

        logger.info("Generating products...")
        products_df = generator.generate_products(10_000)

        logger.info("Generating orders...")
        orders_df = generator.generate_orders(1_000_000)

        # 2. Save to Parquet
        logger.info(f"Saving data to {config.RAW_DATA_DIR}...")
        
        # Dictionary mapping filenames to DataFrames
        datasets = {
            "customers.parquet": customers_df,
            "products.parquet": products_df,
            "orders.parquet": orders_df
        }

        print("\n" + "=" * 60)
        print(f"{'File Name':<25} | {'Rows':<10} | {'Size (MB)':<10}")
        print("-" * 60)

        for filename, df in datasets.items():
            file_path = config.RAW_DATA_DIR / filename
            
            # Save as Parquet (requires pyarrow or fastparquet)
            df.to_parquet(file_path, index=False)
            
            # Calculate size
            size_mb = os.path.getsize(file_path) / (1024 * 1024)
            print(f"{filename:<25} | {len(df):<10,} | {size_mb:>10.2f}")

        total_time = time.time() - start_time
        print("=" * 60 + "\n")
        logger.info(f"Process completed successfully in {total_time:.2f} seconds.")

    except Exception as e:
        logger.error(f"Pipeline failed: {e}", exc_info=True)
        sys.exit(1)

if __name__ == "__main__":
    main()