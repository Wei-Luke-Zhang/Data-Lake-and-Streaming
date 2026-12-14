# Runbook

## 1. Prepare data and model

The committed sample and model are ready to use. To reproduce them from the
full course dataset:

```bash
python3 prepare_sample.py /path/to/creditcard.csv \
  --output data/creditcard_sample.csv --normal 2000 --fraud 100 --seed 42
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python -m model.train_model
```

The label and original relative `Time` field are excluded from model features.
The saved artifact contains ordered features, scaler parameters, model
coefficients, intercept, threshold, baseline statistics, and training metrics.

## 2. Start Kafka and Spark

```bash
docker compose up -d --wait
bash kafka/create_topic.sh
```

The topic has one partition so the finite demonstration preserves source event
order. A production workload could increase partitions and key records by an
account identifier while accepting that there is no global order.

## 3. Publish events

```bash
.venv/bin/python kafka/producer.py \
  --drift-after 0.5 --amount-multiplier 6
```

The first half uses the sampled values. The second half injects a controlled
feature shift for monitoring: `Amount` is multiplied by six and `V4` increases
by 2.5. Use `--drift-after -1` to disable this experiment.

## 4. Run the three Spark jobs

All jobs use the Spark 3.5.10 Kafka connector:

```bash
connector=org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.10
```

Streaming inference:

```bash
docker compose exec -T spark /opt/spark/bin/spark-submit \
  --conf spark.jars.ivy=/tmp/.ivy2 --packages "$connector" \
  /opt/lab/spark/stream_inference.py --sink json --available-now \
  --output /opt/lab/output/inference \
  --checkpoint /opt/lab/checkpoints/inference
```

Anomaly detection:

```bash
docker compose exec -T spark /opt/spark/bin/spark-submit \
  --conf spark.jars.ivy=/tmp/.ivy2 --packages "$connector" \
  /opt/lab/spark/anomaly_detection.py --sink json --available-now \
  --output /opt/lab/output/anomalies \
  --checkpoint /opt/lab/checkpoints/anomalies
```

Drift monitoring:

```bash
docker compose exec -T spark /opt/spark/bin/spark-submit \
  --conf spark.jars.ivy=/tmp/.ivy2 --packages "$connector" \
  /opt/lab/spark/monitoring.py --sink json --available-now \
  --output /opt/lab/output/monitoring \
  --checkpoint /opt/lab/checkpoints/monitoring
```

Remove `--available-now` and choose `--sink console` for continuous micro-batch
demonstrations. Each job has a different checkpoint because checkpoint state is
query-specific and must not be shared.

## 5. Stop

```bash
docker compose stop
```

Use `docker compose down -v` only when retained Kafka data is no longer needed.
