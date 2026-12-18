# Sales Data Pipeline (CSV, PySpark, MongoDB)

A Big Data project that builds a complete pipeline: it **extracts** sales data from a CSV file, **cleans and aggregates** it with PySpark, then **stores** the results in MongoDB. Everything runs in **Docker**.

## Features

- Reads a 10,000-row sales CSV with PySpark (header and automatic schema inference)
- Keeps the columns needed for the analysis and drops rows with missing prices or quantities
- Aggregates by product type: average unit price and total quantity sold
- Stores the results in MongoDB with PyMongo, clearing the collection first so reruns do not create duplicates
- Writes execution logs, a short summary and a MongoDB check to the `logs/` folder
- Fully containerized with a custom Dockerfile and Docker Compose

## Tech Stack

| Step | Tool |
|---|---|
| Data source | CSV file |
| Extraction | PySpark 3.5.0 (CSV reader) |
| Cleaning and aggregation | PySpark 3.5.0 |
| Storage | MongoDB 6.0 via PyMongo 4.6.1 |
| Execution | Docker and Docker Compose (Python 3.9 image with Java) |

## Dataset

- **File**: `dataset/dataset.csv`
- **Format**: CSV with a header row, 14 columns, 10,000 rows
- **Content**: sales orders (one row per order) with the region, country, product type, sales channel, quantities, prices, costs and profits

| Column | Meaning |
|---|---|
| `Region` | Geographic region |
| `Country` | Country |
| `Item Type` | Product type |
| `Sales Channel` | Sales channel (Online / Offline) |
| `Order Priority` | Order priority |
| `Order Date` | Order date |
| `Order ID` | Order identifier |
| `Ship Date` | Shipping date |
| `Units Sold` | Quantity sold |
| `Unit Price` | Price of one unit |
| `Unit Cost` | Cost of one unit |
| `Total Revenue` | Total revenue |
| `Total Cost` | Total cost |
| `Total Profit` | Total profit |

The pipeline uses three columns for the analysis: `Item Type`, `Unit Price` and `Units Sold`.

## Pipeline Architecture

```
┌────────────────────┐     ┌──────────────────────────────┐     ┌─────────────────────────────┐
│ dataset/dataset.csv│ ──▶ │ Container sales_spark_app     │ ──▶ │ Container sales_mongodb     │
│  (CSV source)      │     │ PySpark: read, clean,         │     │ MongoDB 6.0                 │
│                    │     │ aggregate by Item Type        │     │ sales_db.processed_sales    │
└────────────────────┘     └──────────────────────────────┘     └─────────────────────────────┘
                                         │
                                         ▼
                                  logs/ (shared volume)
```

**How it runs:**

1. `docker compose up` starts MongoDB, then the Spark container.
2. The Spark container waits 10 seconds for MongoDB to be ready, then runs `executer.sh`.
3. `executer.sh` runs `app/main.py` (PySpark) and saves the logs.
4. `app/main.py` reads the CSV, cleans the data, computes the aggregates and inserts them into MongoDB with `pymongo`.
5. `executer.sh` then checks that the documents are present in MongoDB.

## Project Structure

```
sales_pipeline/
├── app/
│   └── main.py              # PySpark script (extract, clean, aggregate, store)
├── dataset/
│   └── dataset.csv          # Source data
├── logs/                    # Logs produced at run time
│   ├── spark_output.log
│   ├── spark_summary.log
│   └── mongo_check.txt
├── Dockerfile               # Python 3.9 + Java + PySpark image
├── docker-compose.yml       # mongodb and spark_app services
├── executer.sh              # Runs the job, writes the logs, checks MongoDB
└── requirements.txt         # pyspark==3.5.0, pymongo==4.6.1
```

## Docker Configuration

### Dockerfile

- Base image: `python:3.9-slim`
- Installs **Java** (`default-jre`) and `procps`, both required by PySpark
- Installs the Python dependencies from `requirements.txt`: **PySpark 3.5.0** and **PyMongo 4.6.1**
- Working directory: `/workspace`

### docker-compose.yml

| Service | Image | Container | Role |
|---|---|---|---|
| `mongodb` | `mongo:6.0` | `sales_mongodb` | Storage database |
| `spark_app` | built from the `Dockerfile` | `sales_spark_app` | Runs the PySpark pipeline |

- **Port**: MongoDB is reachable from the host on `localhost:27018` (the internal port stays `27017`).
- **Data volume**: `sales_mongodb_data` keeps the MongoDB data even if the containers are removed.
- **Shared folder**: `.:/workspace` mounts the whole project folder into the `spark_app` container. This makes it possible to:
  - edit the code (`app/main.py`) or the dataset on the host without rebuilding the image;
  - read the files produced by the container directly in `logs/`.
- **MongoDB address between containers**: `mongodb://mongodb:27017/` (the service name is used, not `localhost`).

## Getting Started

**Prerequisite**: Docker Desktop installed and running.

**1. Get the project**

```bash
git clone https://github.com/ziouanes/sales_pipeline.git
cd sales_pipeline
```

**2. Build and start the containers**

```bash
docker compose up -d --build
```

**3. Follow the execution** (wait for the `All done!` message)

```bash
docker compose logs -f spark_app
```

The pipeline first waits 10 seconds for MongoDB, then runs the Spark job (a few dozen seconds). The container then stays up so the logs can be inspected. Stop following with `Ctrl + C`.

**4. Check the results**

```bash
cat logs/spark_summary.log
cat logs/mongo_check.txt
```

**5. Check the data in MongoDB** (see [Storage in MongoDB](#storage-in-mongodb))

**6. Stop the project**

```bash
docker compose down        # stops the containers, keeps the MongoDB data
docker compose down -v     # stops them and also deletes the MongoDB data
```

**Rerun the processing without rebuilding everything:**

```bash
docker compose restart spark_app
```

`executer.sh` ends with `tail -f /dev/null` to keep the container running, so the job is rerun by restarting the service, not with `docker compose exec`.

## Processing (Cleaning and Aggregation)

`app/main.py` performs the following steps:

| # | Step | Details |
|---|---|---|
| 1 | **Extraction** | Reads `dataset/dataset.csv` with PySpark (`header=True`, `inferSchema=True`: column types are inferred automatically) |
| 2 | **Column selection** | Keeps `Item Type`, `Unit Price`, `Units Sold` |
| 3 | **Null removal** | `dropna` on `Unit Price` and `Units Sold` |
| 4 | **Check** | Prints the number of remaining rows (**10,000** in the last run) |
| 5 | **Aggregation** | Groups by `Item Type`: average unit price (rounded to 2 decimals) and total quantity sold |
| 6 | **Storage** | Deletes the old documents of the collection, then inserts the new results into MongoDB |

Notes:

- Step 6 starts with `delete_many({})`, so rerunning the pipeline does not create duplicates in MongoDB.
- The average unit price is a **simple mean** of the prices, not weighted by quantity.

## Results

Last run: **10,000 rows** analysed, **12 product types**, **12 documents** stored in MongoDB.

| Product type | Average unit price (`Avg_Price`) | Total quantity sold (`Total_Quantity`) |
|---|---:|---:|
| Baby Food | 255.28 | 4,197,006 |
| Cereal | 205.70 | 4,203,394 |
| Meat | 421.89 | 3,985,390 |
| Household | 668.27 | 4,336,803 |
| Vegetables | 154.06 | 4,238,098 |
| Beverages | 47.45 | 3,910,436 |
| Office Supplies | 651.21 | 4,120,263 |
| Cosmetics | 437.20 | 4,103,290 |
| Personal Care | 81.73 | 4,402,827 |
| Fruits | 9.33 | 4,055,921 |
| Snacks | 152.58 | 4,122,781 |
| Clothes | 109.28 | 4,352,350 |

**Reading the results:**

- Highest average unit price: **Household** (668.27).
- Lowest average unit price: **Fruits** (9.33).
- Highest quantity sold: **Personal Care** (4,402,827 units).
- Lowest quantity sold: **Beverages** (3,910,436 units).

## Storage in MongoDB

| Setting | Value |
|---|---|
| Database | `sales_db` |
| Collection | `processed_sales` |
| Address from a container | `mongodb://mongodb:27017/` |
| Address from the host | `mongodb://localhost:27018/` |
| Library | `pymongo` |

**Document format:**

```json
{
  "_id": "ObjectId(...)",
  "Item Type": "Fruits",
  "Avg_Price": 9.33,
  "Total_Quantity": 4055921
}
```

**Inspect the data:**

```bash
docker compose exec mongodb mongosh
```

```javascript
use sales_db
db.processed_sales.countDocuments()      // 12
db.processed_sales.find().pretty()
db.processed_sales.find().sort({ Avg_Price: -1 }).limit(3)
```

You can also connect from an external client (MongoDB Compass, for example) with `mongodb://localhost:27018/`.

## Logs

`executer.sh` writes three files to the `logs/` folder:

| File | Content |
|---|---|
| `spark_output.log` | Full output of the PySpark job |
| `spark_summary.log` | Summary: insertion success and number of rows after cleaning |
| `mongo_check.txt` | Number of documents found in MongoDB |

Example `spark_summary.log`:

```
=== My Pipeline Summary ===
>>> Success! Inserted 12 rows into MongoDB.
>>> Rows left after cleaning: 10000
```

Example `mongo_check.txt`:

```
MongoDB check: Found 12 documents saved successfully.
```

The Spark log contains two technical warnings (`NativeCodeLoader` and `GarbageCollectionMetrics`). They are expected in this Java/Spark environment and do not affect the processing.

## Troubleshooting

| Problem | Solution |
|---|---|
| `Error saving to mongo` or `Failed to connect to mongo` in the logs | MongoDB was not ready yet. Rerun with `docker compose restart spark_app` |
| Port `27018` is already in use | Change the host port in `docker-compose.yml` (for example `"27019:27017"`) |
| The logs are empty | Wait a moment, then check with `docker compose logs spark_app` |
| Start from scratch | `docker compose down -v`, then `docker compose up -d --build` |

## Limitations and Possible Improvements

- **Cleaning**: only null values are handled. Duplicate removal (`Order ID`), filtering of invalid values (`Units Sold <= 0`, `Unit Price <= 0`) and a before/after cleaning report could be added.
- **Aggregations**: other columns (`Total Revenue`, `Total Profit`, `Region`, `Sales Channel`) could produce more indicators, for example in a second MongoDB collection.
- **Real-time data**: the CSV could be replaced by an API or a stream, with a **Kafka** producer and consumer.
- **Storage**: HDFS or HBase could be used for larger volumes.
- **Robustness**: `sleep 10` could be replaced by a MongoDB availability check (a `healthcheck` in `docker-compose.yml`).
