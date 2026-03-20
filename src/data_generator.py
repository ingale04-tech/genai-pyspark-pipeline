import logging
import random
import uuid
from datetime import datetime, timedelta
from typing import List, Dict, Any

import numpy as np
import pandas as pd
from faker import Faker
from tqdm import tqdm
from src.config import RAW_DATA_DIR

logger = logging.getLogger(__name__)

class SyntheticDataGenerator:
    """
    Generates synthetic e-commerce data using NumPy distributions and Faker.
    """

    def __init__(self, seed: int = 42):
        """
        Initialize the generator.

        Args:
            seed (int): Random seed for reproducibility.
        """
        self.fake = Faker()
        Faker.seed(seed)
        random.seed(seed)
        np.random.seed(seed)
        
        # Cache generated dataframes
        self.customers_df: pd.DataFrame = pd.DataFrame()
        self.products_df: pd.DataFrame = pd.DataFrame()
        self.orders_df: pd.DataFrame = pd.DataFrame()

    def generate_customers(self, count: int = 100_000) -> pd.DataFrame:
        """
        Generate customer data.
        
        Features:
            - Age: Normal distribution around 35.
        """
        logger.info(f"Generating {count} customers with normal distribution for age...")
        
        # Batch generation for Faker attributes to improve performance
        data = []
        for _ in tqdm(range(count), desc="Generating Customer Profiles"):
            data.append({
                "customer_id": str(uuid.uuid4()),
                "name": self.fake.name(),
                "email": self.fake.email(),
                "city": self.fake.city(),
                "country": self.fake.country(),
                # Generate registration date within last 2 years
                "registration_date": self.fake.date_between(start_date="-2y", end_date="today")
            })
        
        df = pd.DataFrame(data)
        
        # Vectorized generation for numerical columns
        # Age: Normal distribution, mean=35, std=10, clipped to realistic 18-90
        ages = np.random.normal(loc=35, scale=10, size=count)
        df["age"] = np.clip(ages, 18, 90).astype(int)
        
        self.customers_df = df
        return df

    def generate_products(self, count: int = 10_000) -> pd.DataFrame:
        """
        Generate product data.
        
        Features:
            - Categories: Electronics, Clothing, Home, Sports, Books
            - Price: Uniform 10-500
        """
        logger.info(f"Generating {count} products...")
        
        categories = ["Electronics", "Clothing", "Home", "Books", "Sports"]
        
        data = []
        for _ in tqdm(range(count), desc="Generating Products"):
            data.append({
                "product_id": str(uuid.uuid4()),
                "name": self.fake.catch_phrase(),
                "category": random.choice(categories),
            })
            
        df = pd.DataFrame(data)
        
        # Vectorized stats
        df["price"] = np.round(np.random.uniform(10, 500, size=count), 2)
        df["stock"] = np.random.randint(0, 1000, size=count)
        df["rating"] = np.round(np.random.uniform(1, 5, size=count), 1)
        
        self.products_df = df
        return df

    def generate_orders(self, count: int = 1_000_000) -> pd.DataFrame:
        """
        Generate order data.
        
        Features:
            - Customer Selection: Pareto distribution (20% customers make 80% orders).
        """
        if self.customers_df.empty or self.products_df.empty:
            logger.error("Customers or products missing. Run generate_customers and generate_products first.")
            return pd.DataFrame()

        logger.info(f"Generating {count} orders with Pareto distribution for customer selection...")

        customer_ids = self.customers_df["customer_id"].values
        product_ids = self.products_df["product_id"].values
        num_customers = len(customer_ids)

        # 1. Select Customers using Pareto Distribution
        # Alpha ~ 1.16 approximates the 80/20 rule.
        # We generate Pareto values, sort them to map to indices, and sample.
        # Simpler approach: Weights = 1 / index^alpha
        alpha = 1.16
        weights = 1.0 / (np.arange(1, num_customers + 1) ** alpha)
        weights /= weights.sum()
        
        logger.info("Sampling customer indices (this may take a moment)...")
        # Using random.choice with weights is computationally expensive for 1M+ items.
        # Optimization: Use indices generated from a bounded power law or mapped Pareto.
        # Here we stick to numpy choice for correctness of distribution, optimized by using indices.
        chosen_indices = np.random.choice(np.arange(num_customers), size=count, p=weights)
        selected_customers = customer_ids[chosen_indices]

        # 2. Select Products (Uniformly)
        selected_products = np.random.choice(product_ids, size=count)

        # 3. Generate Dates
        # Random dates within last year
        days_back = np.random.randint(0, 365, size=count)
        today = np.datetime64('today')
        order_dates = today - days_back.astype("timedelta64[D]")

        # Construct DataFrame
        df = pd.DataFrame({
            "order_id": [str(uuid.uuid4()) for _ in range(count)], # UUID gen is still linear
            "customer_id": selected_customers,
            "product_id": selected_products,
            "quantity": np.random.randint(1, 11, size=count),
            "order_date": order_dates
        })
        
        self.orders_df = df
        return df

    def save_to_csv(self):
        """Save generated DataFrames to raw data directory."""
        if not self.customers_df.empty:
            self.customers_df.to_csv(RAW_DATA_DIR / "customers.csv", index=False)
            logger.info("Saved customers.csv")
        
        if not self.products_df.empty:
            self.products_df.to_csv(RAW_DATA_DIR / "products.csv", index=False)
            logger.info("Saved products.csv")
            
        if not self.orders_df.empty:
            self.orders_df.to_csv(RAW_DATA_DIR / "orders.csv", index=False)
            logger.info("Saved orders.csv")

if __name__ == "__main__":
    # Default generation settings
    generator = SyntheticDataGenerator()
    
    # Generate Data
    generator.generate_customers(100_000)
    generator.generate_products(10_000)
    generator.generate_orders(1_000_000)
    
    # Save to disk for Spark processing
    generator.save_to_csv()