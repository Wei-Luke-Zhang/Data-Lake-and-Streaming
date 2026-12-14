# Lab Notes

## Phase 1: streaming inference

Model training is deliberately outside the streaming query. The offline step
fits a standardized, class-balanced logistic regression and saves a JSON model
artifact. Spark turns those parameters into column expressions, so every event
receives a prediction without a Python UDF or per-event model reload.

The held-out sample produced ROC-AUC 0.944, recall 0.80, and F1 0.656. These
figures describe the enriched course sample, not the original population. The
sample's fraud rate is 4.76%, much higher than the full dataset's roughly 0.17%,
so the metrics are a reproducible lab result rather than a production estimate.

## Phase 2: anomaly detection

"Normal" behavior is defined by the saved training baseline. An event is an
anomaly when the classifier predicts fraud or its amount is at least five
standard deviations from the baseline mean. The real Spark run flagged 441 of
2,100 events. Of those, 404 were model alerts and 37 were amount-only alerts.

This combination illustrates two different signals: supervised model risk uses
labels learned offline, while the z-score can detect an extreme value without a
fraud label. A production rule would calibrate separate thresholds against the
cost of false positives and missed fraud.

## Phase 3: drift monitoring

The producer injects a known shift halfway through the stream. Spark groups
events into 30-minute event-time windows with a 10-minute watermark and tracks
mean risk, predicted fraud rate, observed label rate, amount, anomaly rate, and
the fraction of deliberately shifted records.

Mean fraud probability increased from 0.117 on clean events to 0.346 on shifted
events. The monitor flagged 45 of 48 windows containing injected drift and 5 of
47 clean windows. The first mixed window, starting at 23:30, had a predicted
fraud rate of 0.25 and was flagged for prediction drift.

The integration confusion matrix after injecting drift was TP 94, FP 310, TN
1,690, FN 6. The high false-positive count is itself useful monitoring evidence:
the model's input distribution changed, so a threshold calibrated on the
training sample no longer behaves the same way.

## Stateful and operational behavior

Inference and event-level anomaly rules are stateless transformations. Windowed
drift metrics are stateful: Spark keeps incomplete windows until the watermark
allows them to close. Checkpoints retain Kafka offsets and state for recovery.
Continuous jobs use micro-batches, so latency depends on the trigger interval as
well as Kafka arrival time and computation.

When drift persists, mitigation should include verifying upstream data, checking
label delay and class balance, recalibrating alert thresholds, retraining on a
reviewed representative window, evaluating the candidate against the current
model, and deploying it with rollback and ongoing monitoring. Drift is a signal
to investigate, not automatic proof that retraining is safe.
