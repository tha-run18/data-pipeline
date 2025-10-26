import pandas as pd  # Import pandas for CSV I/O and data operations
from pathlib import Path  # Import Path for filesystem-safe paths

RAW_PATH = Path("/opt/airflow/data/sales_data.csv")  # Input CSV used by this standalone script
PROCESSED_PATH = Path("/opt/airflow/data/processed_sales.csv")  # Output path for the processed CSV

def transform():  # Transform function for non-Airflow execution
    df = pd.read_csv(RAW_PATH)  # Read the raw sales data
    df["total_value"] = df["price"] * df["quantity"]  # Compute derived revenue metric
    df.to_csv(PROCESSED_PATH, index=False)  # Save results without the DataFrame index column
    print(f" Processed file saved at {PROCESSED_PATH}")  # Print where the output was written
