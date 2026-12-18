# Model Evaluation (v1)

- Temporal split by payload date: train `2026-01-01`–`2026-05-07`, validation `2026-05-08`–`2026-06-03`, test `2026-06-04`–`2026-06-30` (7,552 rows, 111 frauds).
- Validation-selected model: **RandomForest** (validation AUC-PR `0.778976`).
- Business cost: `C_fn=500.0`, `C_fp=10.0`; threshold constraint: recall ≥ `0.80` on validation.
- Test confidence intervals use percentile bootstrap, 1,000 resamples, seed `20261217`; the test split was scored once for both finalists.
- AUC-PR uses trapezoidal area under the precision-recall curve; on validation the bootstrap estimator was `0.779366` vs Spark `areaUnderPR` `0.778976` for the selected forest.

## Final Test Metrics

| Model | Threshold | AUC-PR (95% CI) | Recall (95% CI) | Precision (95% CI) | F1 | TP | FP | FN | TN | Cost |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| LogisticRegression | 0.282900 | 0.3962 [0.3037, 0.5138] | 0.9099 [0.8571, 0.9600] | 0.0950 [0.0774, 0.1140] | 0.1721 | 101 | 962 | 10 | 6479 | 14620 |
| RandomForest | 0.363512 | 0.6809 [0.6011, 0.7598] | 0.9189 [0.8641, 0.9681] | 0.1339 [0.1096, 0.1595] | 0.2337 | 102 | 660 | 9 | 6781 | 11100 |

## Selected Model Segment Recall (RandomForest)

| Segment | Rows | Frauds | Missed frauds | Recall |
|---|---:|---:|---:|---:|
| hour<5 & canal=en_ligne | 82 | 21 | 1 | 0.952381 |
| pays!=MA | 566 | 30 | 2 | 0.933333 |
| burst-flagged | 8 | 8 | 0 | 1.000000 |
| none of these | 6902 | 53 | 6 | 0.886792 |

By requested segment, most misses: none of these (6 false negatives). By transaction category, most misses: alimentation, electronique (3 false negatives each).

## Validation Thresholds

| Model | Validation AUC-PR | Threshold | Recall | Precision | Cost | Status |
|---|---:|---:|---:|---:|---:|---|
| LogisticRegression | 0.484472 | 0.282900 | 0.951220 | 0.113262 | 12160 | feasible |
| RandomForest | 0.778976 | 0.363512 | 0.943089 | 0.151042 | 10020 | feasible |

## Merchant Mismatch Ablation (Step 4b)

All variants use the same chronological split, preprocessing pipeline, manual grid, validation AUC-PR selection, and validation cost threshold (`C_fn=500`, `C_fp=10`, recall ≥ 0.80). Test metrics use the same 1,000-resample bootstrap seed `20261217`.

| Variant | Selected model | Validation AUC-PR | Threshold | Validation recall | Validation precision | Test AUC-PR (95% CI) | Test recall | Test precision | Test F1 | Test FP | Test cost |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| full (RandomForest) | RandomForest | 0.778976 | 0.363512 | 0.943089 | 0.151042 | 0.680929 [0.601100, 0.759831] | 0.918919 | 0.133858 | 0.233677 | 660 | 11100 |
| no_mismatch | RandomForest | 0.752427 | 0.377159 | 0.934959 | 0.145570 | 0.616641 [0.527650, 0.697270] | 0.927928 | 0.128109 | 0.225137 | 701 | 11010 |
| no_mismatch_no_categorie | RandomForest | 0.656790 | 0.290388 | 0.975610 | 0.099834 | 0.446435 [0.350651, 0.536901] | 0.954955 | 0.085900 | 0.157621 | 1128 | 13780 |

## Limits

`is_merchant_cat_mismatch` is defined as transaction `categorie != categorie_commercant`. On the full dataset, mismatch=1 occurs in 282/750 frauds (37.6%) and 0/49,250 legitimate transactions (0.0%); every mismatch row is fraud. This is a generator artifact: fraud rows can receive a category inconsistent with the merchant, while legitimate rows do not. Its single-feature validation AUC-PR is 0.688123, so the tightened sanity gate flags it.

Removing only `is_merchant_cat_mismatch` reduces test AUC-PR from 0.680929 to 0.616641 (drop 0.064288). Removing both mismatch and `categorie` reduces it to 0.446435 (drop 0.234494), which crosses the 0.15 decision threshold.

**Step 4c decision**: `/models/v2` (without `is_merchant_cat_mismatch`, keeping `categorie`) is published as the active model (`active_model=true`), while `/models/v1` is retained only as a non-active reference (`active_model=false`, `role="reference_with_generator_artifact"`). `/models/v1_noartifact` has been deleted because it needlessly removed `categorie` as well — `categorie` is a legitimate incoming Kafka field (not a generator artifact, standalone validation AUC-PR `< 0.50`) whose removal inflicted an avoidable `0.170206` test AUC-PR penalty (`0.616641 -> 0.446435`) and inflated false positives (`701 -> 1,128`).


## Full Model Operating Points (Step 4b)

Each threshold is selected on validation as the highest threshold meeting the target recall, then evaluated unchanged on test. `alerts/1000` counts all alerts per 1,000 transactions.

| Target validation recall | Threshold | Split | Precision | Recall | F1 | Alerts / 1000 | FP | Cost |
|---:|---:|---|---:|---:|---:|---:|---:|---:|
| 0.95 | 0.338587 | validation | 0.135417 | 0.951220 | 0.237082 | 115.11 | 747 | 10470 |
| 0.95 | 0.338587 | test | 0.119351 | 0.927928 | 0.211499 | 114.27 | 760 | 11600 |
| 0.90 | 0.410600 | validation | 0.176190 | 0.902439 | 0.294821 | 83.93 | 519 | 11190 |
| 0.90 | 0.410600 | test | 0.156452 | 0.873874 | 0.265390 | 82.10 | 523 | 12230 |
| 0.85 | 0.479024 | validation | 0.231278 | 0.853659 | 0.363951 | 60.48 | 349 | 12490 |
| 0.85 | 0.479024 | test | 0.205607 | 0.792793 | 0.326531 | 56.67 | 340 | 14900 |
| 0.80 | 0.543000 | validation | 0.320388 | 0.804878 | 0.458333 | 41.17 | 210 | 14100 |
| 0.80 | 0.543000 | test | 0.306773 | 0.693694 | 0.425414 | 33.24 | 174 | 18740 |

## Shuffled-Label Control (5 Seeds)

Each run permutes training labels while preserving the exact training class counts, refits the selected RandomForest pipeline, and evaluates on the unchanged validation labels.

| Shuffle seed | Validation AUC-PR |
|---:|---:|
| 20261217 | 0.009927 |
| 20261218 | 0.010507 |
| 20261219 | 0.009333 |
| 20261220 | 0.010638 |
| 20261221 | 0.009448 |

Validation fraud rate: `0.016387`. Shuffled AUC-PR mean: `0.009971`; sample standard deviation: `0.000594`.

## Active Model `v2` Operating Points (Step 4c)

Each threshold is selected on validation (`2026-05-08`–`2026-06-03`) as the highest threshold achieving the target validation recall, then evaluated unchanged on test (`2026-06-04`–`2026-06-30`, 7,552 rows, 111 frauds). Test recall and precision 95% confidence intervals use 1,000 percentile bootstrap resamples (seed `20261217`).

| Target val recall | Threshold | Val Precision | Val Recall | Test Precision (95% CI) | Test Recall (95% CI) | Test F1 | Test Alerts / 1000 | Test FP | Test Cost |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 0.95 | 0.330371 | 0.128009 | 0.951220 | 0.114379 [0.092896, 0.135109] | 0.945946 [0.900744, 0.982620] | 0.204082 | 121.56 | 813 | 11130 |
| 0.90 | 0.413553 | 0.159483 | 0.902439 | 0.141643 [0.115207, 0.167387] | 0.900901 [0.838983, 0.952838] | 0.244798 | 93.49 | 606 | 11560 |
| 0.85 | 0.498258 | 0.226782 | 0.853659 | 0.195652 [0.157892, 0.233418] | 0.810811 [0.741906, 0.878505] | 0.315236 | 60.91 | 370 | 14200 |
| 0.80 | 0.525252 | 0.259162 | 0.804878 | 0.231608 [0.186992, 0.276962] | 0.765766 [0.689647, 0.840718] | 0.355649 | 48.60 | 282 | 15820 |
