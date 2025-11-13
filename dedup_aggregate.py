from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, when, expr
import os
import glob
import sys


def dedup_aggregate(save_file_path="NF_raw.csv", parquet_file_path="out.parquet", parse=False):
    # Start Spark session

    spark = SparkSession.builder.appName("DeduplicateAndAggregate").getOrCreate()

    # Read the Parquet file
    df = spark.read.parquet(parquet_file_path)

    # Deduplicate (adjust columns as needed)
    dedup_df = df.dropDuplicates(["CB", "UB"])

    # Aggregate: count intronic and exonic reads per cell/UMI
    if parse:
        agg_df = dedup_df.groupBy("CB").agg(
            count(when(col("RE") == 0, True)).alias("intronic_count"),
            count(when(col("RE") == 1, True)).alias("exonic_count")
        )
    else:
        agg_df = dedup_df.groupBy("CB").agg(
            count(when(col("RE") == "N", True)).alias("intronic_count"),
            count(when(col("RE") == "E", True)).alias("exonic_count")
        )

    # Add total_reads and exonic_fraction columns
    agg_df = agg_df.withColumn(
        "total_reads", col("intronic_count") + col("exonic_count")
    )
    # Filter out cells with 0 total reads
    agg_df = agg_df.filter(col("total_reads") > 0)

    agg_df = agg_df.withColumn(
        "nuclear_fraction", expr("intronic_count / (intronic_count + exonic_count)")
    )

    # Save results
    try:
        print(f"Saving results to {os.path.abspath(save_file_path)}")
        agg_df.coalesce(1).write.csv("tmp_spark_dir", header=True, mode='overwrite')
        print("Results saved successfully.")
    except Exception as e:
        print(f"Error saving results: {e}")

    # Rename the output CSV file to final_counts.csv

    output_dir = "aggregated_counts_single.csv"
    part_file = glob.glob(os.path.join(output_dir, "part-*.csv"))[0]
    os.rename(part_file, save_file_path)

    spark.stop()

if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Deduplicate and aggregate RNA-seq data.")
    parser.add_argument("output_file", nargs="?", default="NF_raw.csv", help="Path to the output CSV file.")
    parser.add_argument("parquet_file", nargs="?", default="out.parquet", help="Path to the input Parquet file.")
    parser.add_argument("--parse", action="store_true", help="BAM files are created by the PARSE pipeline.")
    args = parser.parse_args()

    dedup_aggregate(args.output_file, parquet_file_path=args.parquet_file, parse=args.parse)