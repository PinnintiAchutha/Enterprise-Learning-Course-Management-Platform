"""Decision Tree Classifier for Student Intervention Recommendation."""

from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Tuple


@dataclass
class DecisionNode:
    """Node in academic decision tree."""
    feature_index: int = -1
    threshold: float = 0.0
    left: Optional['DecisionNode'] = None
    right: Optional['DecisionNode'] = None
    leaf_value: Optional[str] = None


class AcademicDecisionTree:
    """Pure-Python CART Decision Tree for Learning Intervention Path Assignment."""

    def __init__(self, max_depth: int = 5, min_samples_split: int = 4):
        self.max_depth = max_depth
        self.min_samples_split = min_samples_split
        self.root: Optional[DecisionNode] = None

    def _gini_impurity(self, y: List[str]) -> float:
        if not y:
            return 0.0
        counts: Dict[str, int] = {}
        for item in y:
            counts[item] = counts.get(item, 0) + 1
        total = len(y)
        return 1.0 - sum((cnt / total) ** 2 for cnt in counts.values())

    def _best_split(self, X: List[List[float]], y: List[str]) -> Tuple[int, float, float]:
        best_gain = -1.0
        best_idx = -1
        best_thresh = 0.0
        current_impurity = self._gini_impurity(y)
        n_features = len(X[0]) if X else 0

        for f_idx in range(n_features):
            values = sorted(list(set(row[f_idx] for row in X)))
            for i in range(len(values) - 1):
                thresh = (values[i] + values[i + 1]) / 2.0
                left_y = [y[k] for k in range(len(X)) if X[k][f_idx] <= thresh]
                right_y = [y[k] for k in range(len(X)) if X[k][f_idx] > thresh]

                if not left_y or not right_y:
                    continue

                p_left = len(left_y) / len(y)
                p_right = len(right_y) / len(y)
                gain = current_impurity - (p_left * self._gini_impurity(left_y) + p_right * self._gini_impurity(right_y))

                if gain > best_gain:
                    best_gain = gain
                    best_idx = f_idx
                    best_thresh = thresh

        return best_idx, best_thresh, best_gain

    def _build_tree(self, X: List[List[float]], y: List[str], depth: int = 0) -> DecisionNode:
        if depth >= self.max_depth or len(X) < self.min_samples_split or len(set(y)) == 1:
            most_common = max(set(y), key=y.count) if y else "NO_ACTION"
            return DecisionNode(leaf_value=most_common)

        best_idx, best_thresh, gain = self._best_split(X, y)
        if gain <= 0:
            most_common = max(set(y), key=y.count) if y else "NO_ACTION"
            return DecisionNode(leaf_value=most_common)

        left_X, left_y, right_X, right_y = [], [], [], []
        for i in range(len(X)):
            if X[i][best_idx] <= best_thresh:
                left_X.append(X[i])
                left_y.append(y[i])
            else:
                right_X.append(X[i])
                right_y.append(y[i])

        left_child = self._build_tree(left_X, left_y, depth + 1)
        right_child = self._build_tree(right_X, right_y, depth + 1)
        return DecisionNode(feature_index=best_idx, threshold=best_thresh, left=left_child, right=right_child)

    def fit(self, X: List[List[float]], y: List[str]):
        self.root = self._build_tree(X, y, depth=0)

    def predict_one(self, sample: List[float]) -> str:
        node = self.root
        while node and node.leaf_value is None:
            if sample[node.feature_index] <= node.threshold:
                node = node.left
            else:
                node = node.right
        return node.leaf_value if node else "NO_ACTION"

    def predict(self, X: List[List[float]]) -> List[str]:
        return [self.predict_one(row) for row in X]
