# Machine Learning in Streaming

Completed version of the required course lab from
[nourbenali/Machine-Learning-in-Streaming](https://github.com/nourbenali/Machine-Learning-in-Streaming).

The project trains a logistic-regression fraud model offline, saves its scaler
and coefficients as a versioned JSON artifact, publishes credit-card events to
Kafka, and applies the model with Spark Structured Streaming. The three required
phases are separate jobs with independent output and checkpoints.

## Phases

1. **Streaming inference**: one Kafka event produces one fraud probability and
   prediction without retraining the model.
2. **Anomaly detection**: event-level alerts combine model risk with a baseline
   amount z-score.
3. **Drift monitoring**: 30-minute event-time windows track prediction rate,
   average risk, amount, anomaly rate, and controlled drift indicators.

## Recorded results

- Training sample: 2,100 records, including 100 fraud cases.
- Holdout model quality: ROC-AUC 0.944, recall 0.80, F1 0.656.
- Kafka/Spark integration: all 2,100 records received predictions.
- Controlled drift: 1,050 later events had amount multiplied by six and `V4`
  shifted by 2.5.
- Event anomalies: 441.
- Drift monitoring: 45 of 48 drift windows were flagged, compared with 5 of 47
  clean windows.

See `results/training_metrics.json`, `results/integration_summary.json`, and
[LAB_NOTES.md](LAB_NOTES.md) for interpretation and limitations.

## Offline verification

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python -m model.train_model
.venv/bin/python -B -m unittest -v
docker compose config --quiet
```

See [RUNBOOK.md](RUNBOOK.md) for the real Kafka and Spark commands.
