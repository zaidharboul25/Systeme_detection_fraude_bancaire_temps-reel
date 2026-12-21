# Model comparison on public card-fraud data (Sparkov, full Kaggle set)

On the full Sparkov dataset (1.85M transactions), **XGBoost and scikit-learn's HistGradientBoosting tie for best** on the held-out last 20% of the timeline, with F1 0.930 and 0.929 and AUC-PR 0.972 and 0.974. LightGBM is just behind and gives the fewest false alerts. The ranking is the same as on the earlier truncated copy, and the scores barely moved.

Run locally on 20 December 2026; nothing was committed or pushed. Zaid's pipeline was not changed.

## Data

- **Source:** Kaggle `kartik2112/fraud-detection`, "Credit Card Transactions Fraud Detection Dataset" (`archive.zip`, 212 MB). You downloaded it with your Kaggle account; the zip stays in Downloads, and I unzipped it to `data/kaggle/` on D:.
- **Checked against the original:**

  | File | Rows | Frauds | Dates |
  |---|---|---|---|
  | `fraudTrain.csv` | 1,296,675 | 7,506 | 1 January 2019 to 21 June 2020 |
  | `fraudTest.csv` | 555,719 | 2,145 | 21 June 2020 to 31 December 2020 |

  Together: 1,852,394 rows, 9,651 frauds (0.52%), 999 cardholders. There are no empty values, card numbers are complete, and every transaction ID is unique.
- **The data is simulated, not real customers.** It comes from Brandon Harris's Sparkov transaction simulator: real public third-party data, but not bank data.
- **Kaggle's own file split is ignored:** both files are joined and re-split by time, as before.
- **`unix_time` is shifted to 2012–2013 in the original;** it is used only for ordering and time gaps. The dates in this report come from `trans_date_trans_time`.

## Method (unchanged)

- **Time-based split, 60/20/20 in time order** (no shuffling):

  | Part | Period | Rows | Frauds |
  |---|---|---|---|
  | Train | 1 January 2019 to 7 April 2020 | 1,111,437 | 6,401 |
  | Validation | 7 April to 25 August 2020 | 370,479 | 1,901 |
  | Test | 25 August to 31 December 2020 | 370,478 | 1,349 |

- **Threshold:** for each model, the one that maximizes F1 on validation. It is then applied unchanged to test, and test is scored once.
- **Features:** the same 24, built by `prepare.py`.
  - **Transaction:** amount, hour, weekday, night flag, category, online flag, sex, age, city population, and distance between home and merchant.
  - **Per client, from earlier transactions only:** count so far, usual amount and its spread, amount ÷ usual amount, amount z-score, time since the last payment, distance vs usual distance, share of past payments in the same category, and count and amount in the previous 1 h and 24 h.
  - **Leak check:** a brute-force check on one client passed again on the full data.
- **Training setup:** Python models on the host, with 8 cores. Spark GBT in a separate throwaway container from Zaid's Spark image (`local[2]`, 2 cores, 3 GB), so the live scorer was not disturbed.

## Results on the test period: full data vs the earlier truncated copy

The earlier copy stopped at 1,048,575 rows (10 March 2020); its test period was 13 December 2019 to 10 March 2020, with 1,145 frauds. Different test periods, so compare the rankings, not the decimals.

| Model | AUC-PR full (earlier) | Precision full (earlier) | Recall full (earlier) | F1 full (earlier) | False alerts full | Training time full (earlier) |
|---|---|---|---|---|---|---|
| XGBoost | 0.972 (0.973) | 0.953 (0.941) | **0.907** (0.905) | **0.930** (0.923) | 60 | 33 s (18 s) |
| HistGradientBoosting (scikit-learn) | **0.974** (0.970) | 0.961 (0.956) | 0.898 (0.872) | 0.929 (0.912) | 49 | 28 s (15 s) |
| LightGBM | 0.972 (0.971) | **0.968** (0.954) | 0.886 (0.879) | 0.925 (0.915) | **40** | 26 s (14 s) |
| Random Forest (scikit-learn, 300 trees) | 0.940 (0.943) | 0.942 (0.931) | 0.854 (0.845) | 0.896 (0.886) | 71 | 509 s (232 s) |
| GBTClassifier (Spark MLlib, 100 trees, depth 5) | 0.875 (0.902) | 0.867 (0.877) | 0.781 (0.812) | 0.822 (0.843) | 162 | 276 s on 2 cores (167 s) |

On the full test period, XGBoost catches 1,224 of 1,349 frauds and misses 125. All models raise about 3.3 to 3.5 alerts per 1,000 transactions. Full numbers, thresholds and validation scores are in `results.json`; the earlier run is in `results_truncated.json`.

**Reading the table:**
- **The three boosting libraries are within noise of each other** (AUC-PR within 0.002, F1 within 0.005, on 1,349 test frauds). I did not compute confidence intervals.
- **Pick XGBoost to catch the most fraud,** or LightGBM for the fewest false alerts.
- **More data helped the boosting models slightly** (F1 up 0.007 to 0.017). Spark GBT got slightly worse (AUC-PR 0.902 → 0.875). Its settings are fixed and shallow (depth 5), so this comparison says more about those settings than about Spark.
- **Training times are not like-for-like.** Spark had 2 cores, the Python models 8, and the training set is now 1.11M rows instead of 0.63M.
- **Per-client features still carry the result.** XGBoost on the 11 transaction-only features gets AUC-PR 0.877, recall 0.781 and F1 0.820, against 0.972, 0.907 and 0.930 with all 24. The strongest signals are the night flag, the amount, the category, and the client's spending in the last 1 h and 24 h.
- **Distance from home is still useless here.** Median distance is 78 km for both fraud and normal payments, because Sparkov places merchants at random around each home.
- **Two models needed a regularization fix, chosen on validation only:**
  - **HistGradientBoosting** (earlier run): validation AUC-PR fell from 0.88 to 0.47 without an L2 penalty. It now uses learning rate 0.05, 300 iterations and L2 = 1.
  - **LightGBM** (this run): validation AUC-PR peaked at 0.933 and then fell to 0.60. Its first full-data test score was 0.608. With `reg_lambda=1` it rises steadily to 0.975 on validation, and the table shows that run.
  - **Caveat:** the earlier LightGBM result (0.971) had no penalty.
- **Not tuned:** the other models use one reasonable setting each. Sparkov frauds are known to be easy to separate, so don't expect this level on real bank data. On the project's stand-in data, validation AUC-PR was 0.31.

## Plan: run the live demo on the Sparkov test period

Goal: Kafka replay → scorer → dashboard on the 370,478 held-out test transactions (25 August to 31 December 2020), with a model trained only on the train and validation periods. Only real data from this dataset; no generated stand-in rows and no synthetic fraud bursts. Nothing below has been done yet.

### Step 1: an adapter outside the pipeline (new file, no pipeline changes)
`experiments/real_data_models/to_pipeline_schema.py` writes Sparkov into the three files Zaid's pipeline reads, in a separate folder (not over `data/raw`):

| Pipeline file and field | From Sparkov |
|---|---|
| `clients.csv`: `id_client` | `C` + 6-digit client number |
| `clients.csv`: `ville` | Home city |
| `clients.csv`: `age` | Age from date of birth |
| `clients.csv`: `segment` | Not in the data; one constant value |
| `clients.csv`: `date_inscription` | Not in the data; the client's first transaction date |
| `commercants.csv` | `M` + 5-digit id per merchant name (693 merchants), with its category; no merchant city exists |
| Transactions: `id_transaction`, `montant`, `categorie`, `is_fraud` | `trans_num`, `amt`, `category`, `is_fraud` |
| Transactions: `ts` | `trans_date_trans_time`, which has seconds in the Kaggle files |
| Transactions: `canal` | `en_ligne` for `*_net` categories, `carte_presente` otherwise |
| Transactions: `ville` | Home city (no merchant city exists), so "away from home city" stays 0 |
| Transactions: `pays` | Constant; all US |
| Transactions: `type_carte` | Not in the data; one constant value |

Labels stay in `data/eval/replay_labels.csv` and never go into Kafka messages, the way `replay.py` already works.

### Step 2: choose which model scores live

**A. Zaid's model and scorer, retrained on Sparkov (recommended first).** Run his pipeline unchanged on the adapted files: Bronze, Pig, Hive, `ml/train.py`, threshold and publish, then `hbase/reset_state.sh`, the scorer and the dashboard.
- **Why first:** almost no new code, and it tests his real pipeline on real data. His online features already cover most of what helped here: past average amount, the last 5 amounts, counts in the last 1 h and 24 h, and time since the last payment.
- **Cost:** his features about country, card type, segment and "away from home city" are constant here and add nothing.

**B. XGBoost or LightGBM from this comparison in the scorer.** Better scores, but it needs scorer changes:
- new per-client state (amount standard deviation, category counts, amount in the last 24 h);
- merchant coordinates in the Kafka message;
- loading a non-Spark model.

Do this only after A works, and only with your go-ahead, because it changes Zaid's code.

### Step 3: dates and sizes to fix before running A

- **The dates assume Zaid's calendar** (train from 2026-01-01, validation 2026-05-08 to 2026-06-03, test 2026-06-04 to 2026-06-30). The profile cutoff (`hbase/reset_state.sh`, `hbase/bootstrap_profiles.py`), the dashboard's Hive query (`dashboard/data.py`, `day >= '2026-06-04'`) and `streaming/equivalence_check.py` repeat them.
  - **Easiest:** shift every Sparkov timestamp by one fixed offset, so the test period lines up with Zaid's test days.
  - **Problem:** the Sparkov test period is 129 days and Zaid's is 27. Either pass the cutoff and dates as the parameters these scripts already accept (`--cutoff`, `--from-date`/`--to-date`, `--first-day`/`--last-day`), or replay only part of the test period.
  - **Still to check:** how `ml/train.py` picks its split days. The dates are recorded in `ml/model_v2_metadata.json`.
- **Volume:** 1.85M rows instead of 60,000. Pig took 4 minutes for 60,000 rows here, so the batch run would probably take over an hour; training on a sample of train days would cut that. The test period averages about 2,900 rows a day, so a one-day replay at 50 messages/s takes about 1 minute, and the whole test period about 2 hours.
- **Limits in the scorer:** city names are stored in 16 bytes, and 1.7% of Sparkov home cities are longer (up to 25 bytes). They need shortening in the adapter or a wider field in the scorer.
- **Pig's validation rules** (allowed categories, amount range, ID formats) must accept Sparkov's 14 categories and amounts up to 28,949. Check them before the batch run.

### Step 4: what to check during the demo

- Every replayed message is scored; rejects are explained.
- Alert precision and recall against `replay_labels.csv` match the offline test numbers for the same model and threshold, within rounding. This is the end-to-end proof that the live path computes the same features as training.
- Latency stays under 5 s at 50 messages/s.

## Files

- **`prepare.py`:** features and time split → `data/features.parquet`. Reads the Kaggle files; add `--truncated` for the earlier copy in `data/raw/`.
- **`common.py`:** the feature list and the shared metric code, with a self-check.
- **`compare.py`:** the four Python models → `results.json`, adding the Spark scores when their file is present.
- **`spark_gbt.py`:** Spark MLlib GBT, run with:

  ```bash
  docker run --rm --memory 3g --cpus 2 -v "<repo>:/workspace" fraud-spark:3.5.3-kafka-hadoop3 spark-submit --master 'local[2]' --driver-memory 2200m /workspace/experiments/real_data_models/spark_gbt.py
  ```

- **`results.json`:** full-data results. **`results_truncated.json`:** the earlier run.
- **Not tracked by Git** (in `.gitignore`): `data/` (981 MB: the Kaggle files, the earlier copy and features) and `.venv/` (this experiment's own Python environment).

To rerun on Windows:

```bash
.venv/Scripts/python prepare.py
docker run …   # the spark_gbt.py command above
.venv/Scripts/python compare.py
```
