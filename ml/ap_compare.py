"""Compare sklearn average_precision_score with Spark areaUnderPR on dumped shuffled-label scores."""

import glob
import sys

import numpy as np
import pandas as pd
from sklearn.metrics import auc, average_precision_score, precision_recall_curve

df = pd.concat(pd.read_csv(p) for p in glob.glob(sys.argv[1] + "/part-*.csv"))
y = df["label"].to_numpy()
base = y.mean()
print(f"rows={len(y)} positives={int(y.sum())} base_rate={base:.6f} distinct_prob1={df['prob1'].nunique()}")
for col in ("prob1", "raw1"):
    s = df[col].to_numpy()
    p, r, _ = precision_recall_curve(y, s)
    ap = average_precision_score(y, s)
    print(f"shuffled model [{col}]: AP={ap:.6f} ({ap/base:.3f}x) trapz(PR)={auc(r, p):.6f}")
rng = np.random.default_rng(20261217)
aps = [average_precision_score(y, rng.random(len(y))) for _ in range(200)]
print(f"uniform random score x200: AP mean={np.mean(aps):.6f} std={np.std(aps, ddof=1):.6f} "
      f"min={min(aps):.6f} max={max(aps):.6f} ({np.mean(aps)/base:.3f}x)")
ap = average_precision_score(y, df["prob1"])
print(f"shuffled-model AP z vs random: {(ap - np.mean(aps))/np.std(aps, ddof=1):+.2f}")
