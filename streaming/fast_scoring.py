"""Score rows with the stages of a fitted /models/v2 PipelineModel, preprocessing in Python and only the forest in the JVM.

Reproduces ImputerModel, StringIndexerModel(handleInvalid=keep), OneHotEncoderModel(dropLast=False, keep),
VectorAssembler and StandardScalerModel(withStd) from the fitted stage parameters, then calls the fitted
RandomForestClassificationModel.predictProbability. Avoids re-planning the 11-stage pipeline in Spark SQL on every
micro-batch (~0.7 s for ~100 rows); results are checked against PipelineModel.transform (streaming/score_parity.py).
"""

from __future__ import annotations

import math

from pyspark.ml.classification import RandomForestClassificationModel
from pyspark.ml.feature import ImputerModel, OneHotEncoderModel, StandardScalerModel, StringIndexerModel, VectorAssembler
from pyspark.ml.linalg import Vectors


class FastPipeline:
    def __init__(self, model):
        stages = model.stages
        imputer = next(s for s in stages if isinstance(s, ImputerModel))
        indexers = [s for s in stages if isinstance(s, StringIndexerModel)]
        encoder = next(s for s in stages if isinstance(s, OneHotEncoderModel))
        assembler = next(s for s in stages if isinstance(s, VectorAssembler))
        scaler = next(s for s in stages if isinstance(s, StandardScalerModel))
        self.forest = next(s for s in stages if isinstance(s, RandomForestClassificationModel))
        if assembler.getHandleInvalid() != "keep" or scaler.getWithMean() or not scaler.getWithStd():
            raise ValueError("unexpected fitted preprocessing (expected keep / withMean=False / withStd=True)")
        if encoder.getDropLast() or encoder.getHandleInvalid() != "keep":
            raise ValueError("unexpected one-hot configuration (expected dropLast=False, handleInvalid=keep)")

        medians = imputer.surrogateDF.collect()[0].asDict()
        self.medians = {name: float(medians[name]) for name in imputer.getInputCols()}
        self.labels, self.sizes = {}, {}
        sizes = {col: int(n) for col, n in zip(encoder.getInputCols(), encoder.categorySizes)}
        for stage in indexers:
            self.labels[stage.getOutputCol()] = {label: i for i, label in enumerate(stage.labelsArray[0])}
            self.sizes[stage.getOutputCol()] = sizes[stage.getOutputCol()] + 1  # encoder keep -> extra invalid bucket
        self.index_to_feature = {s.getOutputCol(): s.getInputCol() for s in indexers}
        onehot_to_index = dict(zip(encoder.getOutputCols(), encoder.getInputCols()))

        self.layout = []  # ("num", feature) or ("cat", feature, index_col)
        for col in assembler.getInputCols():
            if col.endswith("__imputed"):
                self.layout.append(("num", col[: -len("__imputed")]))
            else:
                index_col = onehot_to_index[col]
                self.layout.append(("cat", self.index_to_feature[index_col], index_col))
        self.width = sum(1 if item[0] == "num" else self.sizes[item[2]] for item in self.layout)
        std = scaler.std.toArray()
        self.factor = [1.0 / s if s != 0.0 else 0.0 for s in std]
        if len(self.factor) != self.width:
            raise ValueError(f"scaler width {len(self.factor)} != assembled width {self.width}")

    def vector(self, features: dict):
        values = [0.0] * self.width
        pos = 0
        for item in self.layout:
            if item[0] == "num":
                v = features.get(item[1])
                v = self.medians[item[1]] if v is None or (isinstance(v, float) and math.isnan(v)) else float(v)
                values[pos] = v * self.factor[pos]
                pos += 1
            else:
                labels = self.labels[item[2]]
                index = labels.get(features.get(item[1]), len(labels))  # unseen / null -> the indexer's keep index
                values[pos + index] = 1.0 * self.factor[pos + index]
                pos += self.sizes[item[2]]
        return Vectors.dense(values)

    def probabilities(self, feature_dicts: list) -> list:
        return [float(self.forest.predictProbability(self.vector(f))[1]) for f in feature_dicts]
