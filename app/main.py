import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, sum, round
from pymongo import MongoClient
import logging

# Hide those annoying spark logs so the output is readable
logging.getLogger("py4j").setLevel(logging.ERROR)

def main():
    print(">>> Starting the PySpark Job for my sales pipeline...")
    
    # init spark session
    spark = SparkSession.builder \
        .appName("SalesDataPipeline") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")

    print(">>> Loading the Sales CSV file...")
    df = spark.read.csv("dataset/dataset.csv", header=True, inferSchema=True)
    
    # Step 1: Filter to only the columns I actually care about for the analysis
    print(">>> Filtering columns (keeping Item Type, Unit Price, Units Sold)...")
    df_filtered = df.select("Item Type", "Unit Price", "Units Sold")
    
    # Step 2: Remove nulls.
    print(">>> Dropping rows with null values in Unit Price or Units Sold...")
    df_clean = df_filtered.dropna(subset=["Unit Price", "Units Sold"])
    
    # Just checking how many rows survived the cleaning
    print(f">>> Rows left after cleaning: {df_clean.count()}")
    
    # Step 3: Aggregations. I want to see the average price and total quantity per category
    print(">>> Grouping data and calculating aggregates...")
    df_agg = df_clean.groupBy("Item Type").agg(
        round(avg("Unit Price"), 2).alias("Avg_Price"),
        sum("Units Sold").alias("Total_Quantity")
    )
    
    # show the result in the console before saving
    print(">>> Here is a sample of the aggregated data:")
    df_agg.show()
    
    print(">>> Saving to MongoDB...")
    
    # Converting to a list of dictionaries to insert using pure PyMongo
    records = [row.asDict() for row in df_agg.collect()]
    
    try:
        # connecting to the mongo container
        client = MongoClient('mongodb://mongodb:27017/')
        db = client['sales_db']
        collection = db['processed_sales']
        
        # clear old data so it doesn't duplicate if I run this script multiple times
        collection.delete_many({}) 
        collection.insert_many(records)
        
        print(f">>> Success! Inserted {len(records)} rows into MongoDB.")
    except Exception as e:
        print(f"!!! Error saving to mongo: {e}")
    
    # cleanup
    spark.stop()

if __name__ == "__main__":
    main()
