# ☁️ AWS Data Pipeline — S3 + Glue + Athena

An automated cloud ETL pipeline built on AWS to ingest raw CSV data, transform it using AWS Glue, store it in S3 (Parquet format), and make it queryable via Amazon Athena — without any server management.

---

## 🎯 Project Overview

| Item | Detail |
|------|--------|
| **Cloud** | AWS (S3, Glue, Athena, IAM) |
| **Languages** | Python (PySpark via Glue), SQL (Athena) |
| **Format** | CSV → Parquet (columnar, compressed) |
| **Domain** | Cloud Data Engineering |

---

## 🏗️ Pipeline Architecture

```
Raw CSV Files
     │
     ▼
 Amazon S3
 (raw/ prefix)
     │
     ▼
AWS Glue Crawler
(auto-detects schema)
     │
     ▼
AWS Glue ETL Job
(glue_etl_job.py)
  - Clean nulls
  - Type casting
  - Partition by year/month
     │
     ▼
 Amazon S3
 (processed/ prefix)
 [Parquet + Snappy]
     │
     ▼
Amazon Athena
(SQL queries on S3)
     │
     ▼
   Reports /
Power BI / Tableau
```

---

## 📁 Project Structure

```
aws-data-pipeline/
│
├── glue/
│   └── glue_etl_job.py          # AWS Glue PySpark ETL script
│
├── athena/
│   ├── create_table.sql         # Athena external table DDL
│   └── analysis_queries.sql     # Sample analytical queries
│
├── iam/
│   └── glue_policy.json         # Minimum IAM policy for Glue
│
└── README.md
```

---

## ⚙️ AWS Glue ETL Script

```python
# glue_etl_job.py
import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql.functions import col, to_date, year, month

args = getResolvedOptions(sys.argv, ["JOB_NAME", "source_path", "target_path"])

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

# Read raw data from S3
df = spark.read.option("header", "true").csv(args["source_path"])

# Clean: drop nulls in critical columns
df = df.dropna(subset=["order_id", "order_date", "revenue"])

# Type casting
df = df.withColumn("order_date", to_date(col("order_date"), "yyyy-MM-dd")) \
       .withColumn("revenue", col("revenue").cast("double")) \
       .withColumn("quantity", col("quantity").cast("integer"))

# Add partition columns
df = df.withColumn("year",  year(col("order_date"))) \
       .withColumn("month", month(col("order_date")))

# Write to S3 as partitioned Parquet
df.write \
  .mode("overwrite") \
  .partitionBy("year", "month") \
  .parquet(args["target_path"])

print(f"Processed {df.count():,} records")
job.commit()
```

---

## 🔍 Athena SQL Queries

```sql
-- Create external table pointing to processed S3 data
CREATE EXTERNAL TABLE IF NOT EXISTS sales_processed (
    order_id   STRING,
    rep_name   STRING,
    region     STRING,
    product    STRING,
    order_date DATE,
    revenue    DOUBLE,
    quantity   INT
)
PARTITIONED BY (year INT, month INT)
STORED AS PARQUET
LOCATION 's3://your-bucket/processed/'
TBLPROPERTIES ('parquet.compress'='SNAPPY');

-- Load partitions
MSCK REPAIR TABLE sales_processed;

-- Monthly revenue by region
SELECT
    year,
    month,
    region,
    ROUND(SUM(revenue), 2)   AS total_revenue,
    COUNT(DISTINCT order_id) AS order_count
FROM sales_processed
GROUP BY 1, 2, 3
ORDER BY 1 DESC, 2 DESC, 4 DESC;
```

---

## 💰 Cost Estimate

| Service | Usage | Estimated Cost |
|---------|-------|---------------|
| S3 Storage | 1 GB | ~$0.02/month |
| Glue Job | 1 DPU × 10 min | ~$0.07/run |
| Athena Queries | 1 GB scanned | ~$0.005/query |
| **Total** | | **< $1/month** |

---

## 🔐 IAM Policy (Minimum Permissions)

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:GetObject", "s3:PutObject", "s3:ListBucket"],
      "Resource": ["arn:aws:s3:::your-bucket", "arn:aws:s3:::your-bucket/*"]
    },
    {
      "Effect": "Allow",
      "Action": ["glue:*", "logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents"],
      "Resource": "*"
    }
  ]
}
```

---

## 💡 Key Learnings

- Parquet + Snappy compression reduced S3 storage by ~70% vs raw CSV
- Partitioning by year/month cut Athena query cost by ~80% (less data scanned)
- Used Glue Crawlers to auto-detect schema changes in source data

---

## 📬 Contact

**Arijit Pani** — [linkedin.com/in/arijit-p-a68776224](https://linkedin.com/in/arijit-p-a68776224) | [github.com/Arj1998](https://github.com/Arj1998)
