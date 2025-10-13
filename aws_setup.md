# Step-by-Step Production Pipeline Guide (with code snippets)

## 1. Data Ingestion Machine (AWS EC2) — Secure with mTLS & Key Rotation

**Step 1: Launch EC2 Instance**
- Use AWS Console to launch Amazon Linux 2 or Ubuntu EC2 (t3.medium+).
- Attach IAM role (S3, SecretsManager, CloudWatch).
- Set Security Group:
  - Allow inbound 443 (HTTPS) from LogAgent IP(s).
  - Allow SSH (22) from admin IP.

**Step 2: Configure mTLS with Nginx**
- Generate CA, server, client certs (see [OpenSSL steps](https://docs.nginx.com/nginx/admin-guide/security/https/))
- Store certs in `/etc/ssl/`
- Nginx config:
```nginx name=nginx.conf
server {
  listen 443 ssl;
  ssl_certificate /etc/ssl/server.crt;
  ssl_certificate_key /etc/ssl/server.key;
  ssl_client_certificate /etc/ssl/ca.crt;
  ssl_verify_client on;
  location / {
    proxy_pass http://localhost:3000;
  }
}
```
- Reload Nginx: `sudo systemctl reload nginx`

**Step 3: Cert/Key Rotation**
- Store new certs in AWS Secrets Manager.
- Use cron/SSM to update cert files and reload Nginx.

**Step 4: Deploy Ingestion App**
- Install Node.js: `curl -fsSL https://rpm.nodesource.com/setup_18.x | sudo bash - && sudo yum install -y nodejs`
- Save the following as `/opt/ingest-server.js`:
```javascript name=ingest-server.js
const http = require('http');
const zlib = require('zlib');
const { Kafka } = require('kafkajs');
const API_KEY = process.env.API_KEY || 'my-secret-key';
const kafka = new Kafka({ brokers: ['localhost:9092'] });
const producer = kafka.producer({ allowAutoTopicCreation: true, idempotent: true, maxInFlightRequests: 5, retry: { retries: 10 } });
const PORT = 3000;
const TOPIC = 'logs-ingest';
async function start() {
  await producer.connect();
  http.createServer(async (req, res) => {
    if (req.headers['x-api-key'] !== API_KEY) { res.writeHead(403); res.end('Forbidden'); return; }
    if (req.method !== 'POST') { res.writeHead(405); res.end('Method Not Allowed'); return; }
    const chunks = [];
    req.on('data', chunk => chunks.push(chunk));
    req.on('end', async () => {
      try {
        const body = Buffer.concat(chunks);
        const isGzip = req.headers['content-encoding'] === 'gzip' || req.headers['content-type'] === 'application/gzip';
        const decompressed = isGzip ? zlib.gunzipSync(body) : body;
        const lines = decompressed.toString('utf8').split(/\r?\n/).filter(Boolean);
        for (const line of lines) {
          let key = undefined;
          try { const obj = JSON.parse(line); key = obj.id ? String(obj.id) : undefined; } catch {}
          await producer.send({ topic: TOPIC, messages: [{ key, value: line }], acks: 'all', compression: 2 });
        }
        res.writeHead(201); res.end('Accepted');
      } catch (e) { res.writeHead(500); res.end('Error'); }
    });
  }).listen(PORT, () => console.log('Server running on', PORT));
}
start();
```
- Install dependencies: `npm install kafkajs`
- Test locally:  
  - `curl -X POST --data-binary @test.gz --header "Content-Encoding: gzip" --header "X-API-Key: my-secret-key" https://<EC2_PUBLIC_IP>/`

**Step 5: Systemd Service for Self-Healing**
```ini name=ingest-server.service
[Unit]
Description=Secure Ingestion Server
After=network.target
[Service]
ExecStart=/usr/bin/node /opt/ingest-server.js
Restart=always
Environment=API_KEY=my-secret-key
[Install]
WantedBy=multi-user.target
```
- Install:  
  - `sudo cp ingest-server.service /etc/systemd/system/`
  - `sudo systemctl enable --now ingest-server`

---

## 2. Kafka Streaming (Production Grade)

**Step 1: Launch Kafka (or use AWS MSK)**
- For demo: install Kafka on same EC2, or use MSK in production.
- Create topic:
  - `/opt/kafka/bin/kafka-topics.sh --create --topic logs-ingest --bootstrap-server localhost:9092 --partitions 6 --replication-factor 3`
- Set broker settings for production:
  - `acks=all`, `replication.factor=3`, `min.insync.replicas=2`, `log.retention.hours=168`

---

## 3. Spark Streaming Cluster (Production)

**Step 1: Launch Spark Cluster**
- Use EMR, EKS, or 2 EC2s (1 master, 1+ workers).
- Install Java 11, Spark 3.x.

**Step 2: Spark Job to S3**
- Save as `spark_kafka_to_s3.py`:
```python name=spark_kafka_to_s3.py
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StringType
schema = StructType().add("id", StringType()).add("msg", StringType())
spark = SparkSession.builder.appName("KafkaToS3").getOrCreate()
df = spark.readStream.format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "logs-ingest") \
    .option("startingOffsets", "latest") \
    .load()
lines = df.selectExpr("CAST(value AS STRING) as line")
json_df = lines.select(from_json(col("line"), schema).alias("data"))
out_df = json_df.select(col("data.*"))
out_df.writeStream \
    .format("json") \
    .partitionBy("id") \
    .option("path", "s3a://my-bucket/logs/") \
    .option("checkpointLocation", "/tmp/spark-checkpoint") \
    .outputMode("append") \
    .start() \
    .awaitTermination()
```
- Submit job:
  - `spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.1 spark_kafka_to_s3.py`

---

## 4. Monitoring & Self-Healing

**Step 1: Install Prometheus & node_exporter**
- Download and start node_exporter on each node.
- Prometheus config:
```yaml name=prometheus.yml
global:
  scrape_interval: 15s
scrape_configs:
  - job_name: 'ingest'
    static_configs: [ { targets: ['localhost:3001'] } ]
  - job_name: 'kafka'
    static_configs: [ { targets: ['localhost:9308'] } ]
  - job_name: 'spark'
    static_configs: [ { targets: ['localhost:4040'] } ]
  - job_name: 'node'
    static_configs: [ { targets: ['localhost:9100'] } ]
```

**Step 2: Alerts & Auto-Restart**
- Set up Alertmanager (email/SNS/Slack).
- CloudWatch alarm or Prometheus rule triggers restart via SSM or Lambda if service down.

---

## 5. Git Server & CI/CD Pipeline

**Step 1: Use GitHub/GitLab/Gitea**
- Create repo, push code.

**Step 2: Create CI/CD Workflow**
```yaml name=.github/workflows/deploy.yml
name: Build and Deploy Ingestion
on: [push]
jobs:
  build-deploy:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v3
      - run: npm install
      - run: npm test
      - run: docker build -t ingest:latest .
      - run: echo "Push to registry here"
      - run: echo "Deploy with IaC here"
```

---

## 6. Directory Structure (Example)

```
infra/
  terraform/
    main.tf
app/
  ingest/
    ingest-server.js
    package.json
  spark/
    spark_kafka_to_s3.py
    requirements.txt
monitoring/
  prometheus.yml
  grafana/
README.md
.github/
  workflows/
    deploy.yml
```

---

## 7. What to Try Next

- POST gzipped logs with API key to Nginx endpoint.
- Watch logs appear in Kafka.
- See Spark job write partitioned JSON files to S3.
- Monitor system in Grafana, test auto-restart/self-healing.
- Commit code, see CI/CD pipeline run.

---

**Ready to upload to gist!**  
Copy each code block as a file.  
Let me know if you want Dockerfile, Terraform, or more advanced alerting setup.
