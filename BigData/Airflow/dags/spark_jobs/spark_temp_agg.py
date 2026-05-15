# spark_temp_agg.py
# Usage: spark-submit spark_temp_agg.py <input_csv_path> <output_dir>
# Reads sensor readings CSV: sensor_id,temperature,timestamp
# Outputs aggregated CSV with avg temperature per sensor (total_avg)

import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col

def main(input_csv, output_dir):
    spark = SparkSession.builder.appName("TempAggregator").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    df = spark.read.option("header","true").csv(input_csv)
    # convert temperature to float if needed
    df = df.withColumn("temperature", col("temperature").cast("double"))

    agg = df.groupBy("sensor_id").agg(avg("temperature").alias("avg_temp")).orderBy(col("avg_temp").desc())

    # coalesce 1 for easy read by Airflow host, write CSV folder (Spark writes a folder)
    agg.coalesce(1).write.mode("overwrite").option("header","true").csv(output_dir)

    print(f"Spark: wrote aggregated CSV to {output_dir}")
    spark.stop()

if __name__ == "__main__":
    if len(sys.argv) < 3:
        print("Usage: spark-submit spark_temp_agg.py <input_csv> <output_dir>")
        sys.exit(1)
    main(sys.argv[1], sys.argv[2])