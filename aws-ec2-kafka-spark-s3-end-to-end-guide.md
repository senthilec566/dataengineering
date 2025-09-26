# End-to-End Guide: Ingest Logs from HTTPS Server on AWS EC2 to Kafka, Process with Spark, and Store in S3

## Table of Contents
1. [Create EC2 Instance in AWS](#create-ec2-instance-in-aws)
2. [Install HTTPS Server to Ingest Data](#install-https-server-to-ingest-data)
3. [Ingest Logs from HTTPS Server to Kafka](#ingest-logs-from-https-server-to-kafka)
4. [Set Up Spark Cluster to Consume Data](#set-up-spark-cluster-to-consume-data)
5. [Write Output to S3 Bucket](#write-output-to-s3-bucket)
6. [Authentication and Security](#authentication-and-security)
7. [Generating Load for Testing](#generating-load-for-testing)
8. [References](#references)

---

## 1. Create EC2 Instance in AWS

### Step 1: Login to AWS Console
- Go to [AWS Console](https://console.aws.amazon.com/).

### Step 2: Launch EC2 Instance
- Navigate to **EC2 > Instances > Launch Instances**.
- Choose an Amazon Machine Image (AMI), e.g., **Amazon Linux 2** or **Ubuntu 22.04**.
- Select an instance type (e.g., t2.medium).
- Configure instance details (network, IAM role if needed).
- Add storage as required.
- Add tags (optional).
- Configure security group:
    - Allow **SSH (port 22)** from your IP.
    - Allow **HTTPS (port 443)** from required sources (e.g., 0.0.0.0/0 for public access or restrict to trusted IPs).
- Launch and download/save the key pair (PEM file).

### Step 3: SSH into the Instance
```bash
ssh -i /path/to/your-key.pem ec2-user@<ec2-public-dns>
```

---

## 2. Install HTTPS Server to Ingest Data

### Step 1: Install Nginx (or Apache)
```bash
sudo yum update -y          # Amazon Linux
sudo yum install nginx -y   # Amazon Linux
# Or for Ubuntu:
sudo apt update
sudo apt install nginx -y
```

### Step 2: Configure SSL for HTTPS
- Obtain SSL certificate (use [Let's Encrypt](https://certbot.eff.org/) for free SSL).
```bash
sudo yum install certbot python3-certbot-nginx -y
sudo certbot --nginx
```
- Follow prompts to configure your domain (ensure your EC2 instance has a public DNS and your domain points to it).

### Step 3: Set up an Endpoint to Receive Logs
- Place a script or application (e.g., Python Flask app behind Nginx) to receive POST requests with logs.
- Example Flask app:
```python
from flask import Flask, request
app = Flask(__name__)

@app.route('/logs', methods=['POST'])
def ingest_logs():
    data = request.json
    # Save or forward data here
    return {'status': 'received'}, 200

if __name__ == "__main__":
    app.run(host='0.0.0.0', port=5000)
```
- Proxy /logs in Nginx to localhost:5000.

---

## 3. Ingest Logs from HTTPS Server to Kafka

### Step 1: Install Kafka (on EC2 or use AWS MSK)
- [Download Apache Kafka](https://kafka.apache.org/downloads).
- Unzip and start Zookeeper and Kafka brokers.
- Or use [Amazon MSK](https://aws.amazon.com/msk/) for managed Kafka.

### Step 2: Produce Logs to Kafka
- Modify your HTTPS server to forward received logs to Kafka.
- Example using Python:
```python
from kafka import KafkaProducer
import json

producer = KafkaProducer(
    bootstrap_servers=['kafka-broker:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

@app.route('/logs', methods=['POST'])
def ingest_logs():
    data = request.json
    producer.send('logs-topic', data)
    return {'status': 'received'}, 200
```

---

## 4. Set Up Spark Cluster to Consume Data

### Step 1: Provision Spark Cluster
- Use [Amazon EMR](https://aws.amazon.com/emr/) for managed Spark, or set up manually on EC2 instances.

### Step 2: Install Required Libraries
- Ensure your Spark cluster has Kafka and AWS S3 connectors (e.g., `spark-sql-kafka-0-10` and `hadoop-aws`).

### Step 3: Example Spark Job to Read from Kafka and Write to S3
```python
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("KafkaToS3") \
    .getOrCreate()

df = spark \
  .readStream \
  .format("kafka") \
  .option("kafka.bootstrap.servers", "kafka-broker:9092") \
  .option("subscribe", "logs-topic") \
  .load()

# Assume log messages are in value column as bytes
logs_df = df.selectExpr("CAST(value AS STRING) as message")

query = logs_df \
    .writeStream \
    .format("parquet") \
    .option("path", "s3a://your-s3-bucket/logs/") \
    .option("checkpointLocation", "s3a://your-s3-bucket/checkpoints/") \
    .start()

query.awaitTermination()
```
- Configure AWS credentials for Spark to access S3 (see authentication below).

---

## 5. Write Output to S3 Bucket

### Step 1: Create an S3 Bucket
- Go to **S3 > Create bucket**.
- Set permissions according to your security requirements.

### Step 2: Grant Access
- Attach an IAM role to your Spark cluster/EC2 with permissions to write to S3 bucket.

---

## 6. Authentication and Security

### a. Secure Access to EC2
- Use SSH key pairs for SSH.
- Restrict security group rules (only allow trusted IPs on port 22 and 443).
- Use IAM roles for EC2 to access AWS services securely.

### b. Secure Communication (HTTPS)
- Use SSL certificates for HTTPS endpoints.
- Validate client certificates or use OAuth/JWT for API authentication if ingesting from external sources.

### c. Kafka Authentication
- Enable SASL_SSL on your Kafka cluster for encrypted/authenticated connections.
- Set up Kafka ACLs for producer/consumer authorization.

### d. Spark to S3 Authentication
- Use IAM roles and instance profiles for EMR/Spark.
- For local Spark, configure AWS credentials using environment variables or `~/.aws/credentials`.

---

## 7. Generating Load for Testing

### Option 1: Curl Script
```bash
for i in {1..1000}; do
  curl -k -X POST https://<ec2-public-dns>/logs \
    -H "Content-Type: application/json" \
    -d '{"log": "Test log entry", "timestamp": "'$(date -u +%FT%TZ)'"}'
done
```

### Option 2: Locust or JMeter
- Use [Locust](https://locust.io/) or [Apache JMeter](https://jmeter.apache.org/) for scalable load testing.

---

## 8. References

- [AWS EC2 Documentation](https://docs.aws.amazon.com/ec2/)
- [Nginx Documentation](https://nginx.org/)
- [Kafka Quickstart](https://kafka.apache.org/quickstart)
- [Amazon EMR Documentation](https://docs.aws.amazon.com/emr/)
- [Spark Structured Streaming + Kafka](https://spark.apache.org/docs/latest/structured-streaming-kafka-integration.html)
- [AWS S3 Documentation](https://docs.aws.amazon.com/s3/)
- [Securing Kafka](https://docs.confluent.io/platform/current/kafka/security.html)
- [AWS IAM Roles](https://docs.aws.amazon.com/IAM/latest/UserGuide/id_roles.html)
