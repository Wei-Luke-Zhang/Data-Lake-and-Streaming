# Dataset

The course lab specifies the Kaggle Credit Card Fraud Detection dataset by
ULB's Machine Learning Group. The full `creditcard.csv` was downloaded from the
public TensorFlow mirror of that dataset and was not committed because it is
about 144 MB.

`creditcard_sample.csv` is a deterministic reservoir sample created by:

```bash
python3 prepare_sample.py /path/to/creditcard.csv \
  --output data/creditcard_sample.csv --normal 2000 --fraud 100 --seed 42
```

The sample has 2,100 rows: 2,000 normal and 100 fraud. It intentionally contains
more fraud than the full dataset so the small lab run has enough positive cases
for training and streaming evaluation. The original source has 284,315 normal
and 492 fraud rows.

- Full source SHA-256: `76274b691b16a6c49d3f159c883398e03ccd6d1ee12d9d8ee38f4b4b98551a89`
- Sample SHA-256: `3e1c5308b422b5a2d7276011dc970cb7909e58189496ee94c666c0b7a1c00f53`
