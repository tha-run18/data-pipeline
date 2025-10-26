from datetime import datetime  # Import datetime to configure the DAG's start date
from airflow import DAG  # Import Airflow's DAG class to define the workflow
from airflow.operators.python import PythonOperator  # Import operator to run Python callables as tasks
import sys  # Import sys to modify Python's module search path
from pathlib import Path  # Import Path for robust filesystem path handling
import pandas as pd  # Import pandas for CSV reading and data transformations

sys.path.append(str(Path("/opt/airflow/scripts")))  # Ensure Airflow workers can import helper scripts


RAW_PATH = Path("/opt/airflow/data/sales_data.csv")  # Path to the raw input CSV inside the container
INTERMEDIATE_PATH = Path("/opt/airflow/data/processed_sales.tmp.csv")  # Temp file used for atomic write
PROCESSED_PATH = Path("/opt/airflow/data/processed_sales.csv")  # Final processed CSV output path


def hello_world():  # Simple task to validate DAG/task execution
    print("Hello World")  # Emit a log line to confirm the task ran


def extract(**context):  # Extract stage: validate and surface the raw file path via XCom
    if not RAW_PATH.exists():  # Fail fast if the raw file does not exist
        raise FileNotFoundError(f"Raw CSV not found at {RAW_PATH}")  # Provide a clear error message
    if RAW_PATH.stat().st_size == 0:  # Guard against empty input files
        raise ValueError("Raw CSV is empty")  # Stop the pipeline on invalid input
    print(f"Found raw file at {RAW_PATH} ({RAW_PATH.stat().st_size} bytes)")  # Log discovery and size for observability
    # Pass file path via XCom
    return str(RAW_PATH)  # Return the path so downstream tasks can pull it from XCom


def transform(ti):  # Transform stage: clean and enrich the dataset
    input_path = Path(ti.xcom_pull(task_ids="extract"))  # Retrieve the raw file path from the extract task
    df = pd.read_csv(input_path)  # Load the raw CSV into a DataFrame
    required_cols = {"price", "quantity"}  # Define required columns for the transformation
    if not required_cols.issubset(df.columns):  # Validate schema contains required columns
        raise KeyError(f"Missing required columns: {required_cols - set(df.columns)}")  # Fail with explicit column list
    # Convert to numeric and drop rows with invalid values
    df["price"] = pd.to_numeric(df["price"], errors="coerce")  # Coerce non-numeric prices to NaN for filtering
    df["quantity"] = pd.to_numeric(df["quantity"], errors="coerce")  # Coerce non-numeric quantities to NaN
    df = df.dropna(subset=["price", "quantity"])  # basic data hygiene
    df["total_value"] = df["price"] * df["quantity"]  # Compute per-row revenue metric
    df.to_csv(INTERMEDIATE_PATH, index=False)  # Write to a temp path to avoid partial final writes
    print(f"Wrote intermediate file to {INTERMEDIATE_PATH}")  # Log where the intermediate was saved
    return str(INTERMEDIATE_PATH)  # Return temp path for the load stage


def load(ti):  # Load stage: atomically publish the processed file
    intermediate_path = Path(ti.xcom_pull(task_ids="transform"))  # Get the intermediate file path from transform
    if not intermediate_path.exists():  # Ensure the expected intermediate output exists
        raise FileNotFoundError(f"Intermediate file not found at {intermediate_path}")  # Fail if missing output
    # Atomic replace into final location
    intermediate_path.replace(PROCESSED_PATH)  # Move temp file into final location atomically
    print(f"Loaded processed file to {PROCESSED_PATH}")  # Log successful publish to the final path


with DAG(  # Define the DAG and its schedule/configuration
    dag_id="simple_etl_dag",  # Human-readable unique identifier for this DAG
    description="A simple ETL DAG that prints and transforms data",  # Brief description for the UI
    schedule_interval="@daily",  # Run the DAG once per day
    start_date=datetime(2025, 1, 1),  # Anchor date for scheduling; no runs before this
    catchup=False,  # Do not backfill runs between start_date and now
    tags=["etl", "beginner"],  # Apply UI tags for discoverability
) as dag:

    hello = PythonOperator(  # Task: run the hello_world function
        task_id="hello_world",  # Unique task identifier
        python_callable=hello_world,  # The callable executed by this task
    )

    extract_task = PythonOperator(  # Task: execute the extract stage
        task_id="extract",  # Task id for extract
        python_callable=extract,  # Callable that performs extraction and validation
    )

    transform_task = PythonOperator(  # Task: perform data transformation
        task_id="transform",  # Task id for transform
        python_callable=transform,  # Callable that transforms and writes intermediate
    )

    load_task = PythonOperator(  # Task: publish processed data to final location
        task_id="load",  # Task id for load
        python_callable=load,  # Callable that atomically moves intermediate to final
    )

    hello >> extract_task >> transform_task >> load_task  # Define task execution order (dependencies)


