# genai-pyspark-pipeline
Synthetic data generation and PySpark analytics with Vibe Coding

## Project Structure

- `src/data_generator.py`: Generates synthetic customers, products, and orders using Faker.
- `src/spark_analytics.py`: Processes data using PySpark to calculate revenue stats.
- `data/`: Stores raw CSVs and processed analytics output.

## Setup

1. Create a virtual environment:
   ```bash
   python -m venv .venv
   source .venv/bin/activate  # or .venv\Scripts\activate on Windows
   ```
2. Install dependencies:
   ```bash
   pip install -r requirements.txt
   ```

## Usage

1. **Generate Data**:
   ```bash
   python -m src.data_generator
   ```
2. **Run Analytics**:
   ```bash
   python -m src.spark_analytics
   ```
