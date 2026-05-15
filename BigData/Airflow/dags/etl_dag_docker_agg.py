from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from datetime import datetime
import os

# ---- FOLDER PATHS (shared volume between Airflow & Spark container) ----
BASE_DIR = "/opt/airflow/dags"
DATA_DIR = f"{BASE_DIR}/data"
OUT_DIR = f"{BASE_DIR}/outputs"
SPARK_JOB = f"{BASE_DIR}/spark_jobs/spark_temp_agg.py"

# ---- Create folders if missing ----
os.makedirs(DATA_DIR, exist_ok=True)
os.makedirs(OUT_DIR, exist_ok=True)

# ----------------------------------------------------------------------------
# TASK 1: PREPARE INPUT CSV (PythonOperator)
# ----------------------------------------------------------------------------
def generate_input_csv():
    import pandas as pd
    
    df = pd.DataFrame({
        "sensor_id": ["A", "A", "B", "B", "C"],
        "temperature": [30, 32, 28, 29, 31]
    })
    df.to_csv(f"{DATA_DIR}/input.csv", index=False)
    print("Input CSV generated at:", f"{DATA_DIR}/input.csv")


# ----------------------------------------------------------------------------
# TASK 2: RUN SPARK JOB using docker exec
# ----------------------------------------------------------------------------
SPARK_CMD = f"""
docker exec bigdata /opt/spark/bin/spark-submit \
    /app/spark_jobs/spark_temp_agg.py
"""

# ----------------------------------------------------------------------------
# TASK 3: VISUALIZE OUTPUT (PythonOperator)
# ----------------------------------------------------------------------------
def visualize_results():
    import pandas as pd
    import matplotlib.pyplot as plt

    spark_output_dir = f"{OUT_DIR}/spark_output"
    
    # Find CSV file created by Spark
    files = [f for f in os.listdir(spark_output_dir) if f.endswith(".csv")]
    if not files:
        raise FileNotFoundError("No CSV produced by spark job.")

    csv_path = f"{spark_output_dir}/{files[0]}"

    df = pd.read_csv(csv_path)
    print("Spark output:\n", df)

    # ---- Plot bar chart ----
    plt.figure(figsize=(4, 3))
    plt.bar(df["sensor_id"], df["avg_temp"])
    plt.xlabel("Sensor ID")
    plt.ylabel("Avg Temperature")
    plt.title("Temperature Aggregation by Spark")

    output_img = f"{OUT_DIR}/plot.png"
    plt.savefig(output_img)
    plt.close()

    print("Visualization saved at:", output_img)


# ----------------------------------------------------------------------------
# DAG DEFINITION
# ----------------------------------------------------------------------------
with DAG(
    dag_id="demo_temp_agg_docker_exec",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
    tags=["spark", "docker", "etl"],
) as dag:

    task_prepare = PythonOperator(
        task_id="prepare_input_csv",
        python_callable=generate_input_csv,
    )

    task_run_spark = BashOperator(
        task_id="run_spark_in_container",
        bash_command=SPARK_CMD,
    )

    task_visualize = PythonOperator(
        task_id="visualize_output",
        python_callable=visualize_results,
    )

    task_prepare >> task_run_spark >> task_visualize