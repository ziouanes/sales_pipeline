#!/bin/bash

# My pipeline executer script
# This script runs the spark job and saves the logs

echo "-> Starting the Spark data pipeline..."

mkdir -p logs

# Run the python script and save all the output to a log file so it's not super messy in the console
python app/main.py > logs/spark_output.log 2>&1

echo "-> Spark job finished!"

# creating a quick summary so I don't have to read the whole log
echo "=== My Pipeline Summary ===" > logs/spark_summary.log
grep -i ">>> Success!" logs/spark_output.log >> logs/spark_summary.log
grep -i "Rows left" logs/spark_output.log >> logs/spark_summary.log

# Double check if the data actually made it into mongo
echo "-> Checking MongoDB to confirm the data is there..."
python -c "
from pymongo import MongoClient
try:
    client = MongoClient('mongodb://mongodb:27017/')
    count = client['sales_db']['processed_sales'].count_documents({})
    print(f'MongoDB check: Found {count} documents saved successfully.')
except Exception as e:
    print('Failed to connect to mongo:', e)
" > logs/mongo_check.txt

echo "-> All done! Check the logs/ folder to see the results."
# Need to keep the container running so docker-compose doesn't just exit immediately
tail -f /dev/null
