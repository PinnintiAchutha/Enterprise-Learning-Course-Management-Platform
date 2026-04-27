"""Feedforward Neural Network for Cognitive Mastery Pacing."""

from dataclasses import dataclass
from typing import Any, Dict, List, Optional
import math
import random


class DenseLayer:
    """Fully connected neural network layer."""
    def __init__(self, in_features: int, out_features: int, seed: int = 42):
        random.seed(seed)
        self.weights = [[(random.random() - 0.5) * 0.1 for _ in range(out_features)] for _ in range(in_features)]
        self.biases = [0.0 for _ in range(out_features)]

    def forward(self, x: List[float]) -> List[float]:
        out = []
        for j in range(len(self.biases)):
            val = self.biases[j] + sum(x[i] * self.weights[i][j] for i in range(len(x)))
            out.append(val)
        return out


class AcademicMasteryMLP:
    """Multi-Layer Perceptron predicting final course mastery score from multi-channel telemetry."""

    def __init__(self):
        self.layer1 = DenseLayer(8, 16, seed=1)
        self.layer2 = DenseLayer(16, 8, seed=2)
        self.layer3 = DenseLayer(8, 1, seed=3)

    @staticmethod
    def _relu(x: List[float]) -> List[float]:
        return [max(0.0, v) for v in x]

    @staticmethod
    def _sigmoid(v: float) -> float:
        if v < -30:
            return 0.0
        if v > 30:
            return 1.0
        return 1.0 / (1.0 + math.exp(-v))

    def forward(self, features: List[float]) -> float:
        h1 = self._relu(self.layer1.forward(features))
        h2 = self._relu(self.layer2.forward(h1))
        out_raw = self.layer3.forward(h2)[0]
        score = self._sigmoid(out_raw) * 100.0
        return round(score, 2)
