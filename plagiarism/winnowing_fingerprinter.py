"""Winnowing Document Fingerprinting & Plagiarism Detection Engine.

Implements the Schleimer-Wilkerson-Aiken Winnowing algorithm with k-gram rolling hash
to identify verbatim and paraphrased document similarity.
"""

from dataclasses import dataclass
from typing import Any, Dict, List, Set, Tuple
import hashlib
import re


@dataclass
class SimilarityReport:
    """Comparison metrics between two documents."""
    doc_a_fingerprints_count: int
    doc_b_fingerprints_count: int
    shared_fingerprints_count: int
    jaccard_similarity: float
    containment_a_in_b: float
    containment_b_in_a: float
    is_suspicious: bool


class WinnowingFingerprinter:
    """Extracts robust document fingerprints for text and code matching."""

    def __init__(self, k_gram_size: int = 15, window_size: int = 10):
        self.k = k_gram_size
        self.w = window_size

    def _normalize_text(self, text: str) -> str:
        """Strip punctuation and normalize whitespace and casing."""
        return re.sub(r"[^a-z0-9]", "", text.lower())

    def _hash_gram(self, gram: str) -> int:
        """Compute 32-bit hash value for a single k-gram."""
        return int(hashlib.md5(gram.encode("utf-8")).hexdigest()[:8], 16)

    def extract_fingerprints(self, text: str) -> Set[int]:
        """Compute set of winnowed document fingerprint hashes."""
        normalized = self._normalize_text(text)
        if len(normalized) < self.k:
            return set()

        # Generate k-grams and their hashes
        hashes = []
        for i in range(len(normalized) - self.k + 1):
            gram = normalized[i : i + self.k]
            hashes.append(self._hash_gram(gram))

        if len(hashes) < self.w:
            return {min(hashes)} if hashes else set()

        # Winnowing algorithm window min-filter
        fingerprints: Set[int] = set()
        for i in range(len(hashes) - self.w + 1):
            window = hashes[i : i + self.w]
            min_val = min(window)
            fingerprints.add(min_val)

        return fingerprints

    def compare_documents(self, text_a: str, text_b: str, threshold: float = 0.25) -> SimilarityReport:
        """Compute Jaccard similarity and containment scores between two texts."""
        fp_a = self.extract_fingerprints(text_a)
        fp_b = self.extract_fingerprints(text_b)

        if not fp_a or not fp_b:
            return SimilarityReport(
                doc_a_fingerprints_count=len(fp_a),
                doc_b_fingerprints_count=len(fp_b),
                shared_fingerprints_count=0,
                jaccard_similarity=0.0,
                containment_a_in_b=0.0,
                containment_b_in_a=0.0,
                is_suspicious=False
            )

        shared = fp_a.intersection(fp_b)
        union = fp_a.union(fp_b)

        jaccard = len(shared) / float(len(union)) if union else 0.0
        cont_a = len(shared) / float(len(fp_a)) if fp_a else 0.0
        cont_b = len(shared) / float(len(fp_b)) if fp_b else 0.0

        return SimilarityReport(
            doc_a_fingerprints_count=len(fp_a),
            doc_b_fingerprints_count=len(fp_b),
            shared_fingerprints_count=len(shared),
            jaccard_similarity=round(jaccard, 3),
            containment_a_in_b=round(cont_a, 3),
            containment_b_in_a=round(cont_b, 3),
            is_suspicious=jaccard >= threshold
        )
