"""Karp-Rabin Polynomial Rolling Hash and Winnowing Plagiarism Detection Algorithm.

Implements the classic Schleimer, Wilkerson, and Aiken (2003) Winnowing algorithm
for localized fingerprinting of code and text documents with guarantees on match bounds.
"""

from dataclasses import dataclass
from typing import Any, Dict, List, Set, Tuple
import re


@dataclass
class FingerprintMatch:
    """An exact fingerprint match between two documents."""
    hash_value: int
    pos_doc1: int
    pos_doc2: int


class WinnowingPlagiarismDetector:
    """High-accuracy code and document plagiarism detection via Winnowing."""

    PRIME_BASE = 257
    MODULO = 1000000007

    def __init__(self, k_gram_size: int = 15, window_size: int = 10):
        self.k = k_gram_size
        self.t = window_size
        self.base_pow = pow(self.PRIME_BASE, self.k - 1, self.MODULO)

    def normalize_text(self, text: str, preserve_identifiers: bool = False) -> str:
        """Normalize code: remove comments, whitespace, and standardize tokens."""
        # Strip single line comments
        text = re.sub(r'#.*', '', text)
        text = re.sub(r'//.*', '', text)
        # Strip multi-line comments
        text = re.sub(r'/\*.*?\*/', '', text, flags=re.DOTALL)
        # Strip extra whitespace and lower-case
        text = re.sub(r'\s+', '', text.lower())
        return text

    def compute_kgrams(self, text: str) -> List[Tuple[int, int]]:
        """Generate rolling Karp-Rabin hashes for all k-grams: List of (hash, start_pos)."""
        normalized = self.normalize_text(text)
        n = len(normalized)
        if n < self.k:
            return []

        # Initial hash
        curr_hash = 0
        for i in range(self.k):
            curr_hash = (curr_hash * self.PRIME_BASE + ord(normalized[i])) % self.MODULO

        hashes: List[Tuple[int, int]] = [(curr_hash, 0)]

        for i in range(1, n - self.k + 1):
            prev_char = ord(normalized[i - 1])
            next_char = ord(normalized[i + self.k - 1])
            curr_hash = (curr_hash - prev_char * self.base_pow) % self.MODULO
            curr_hash = (curr_hash * self.PRIME_BASE + next_char) % self.MODULO
            hashes.append((curr_hash, i))

        return hashes

    def winnow(self, kgram_hashes: List[Tuple[int, int]]) -> Set[Tuple[int, int]]:
        """
        Apply sliding window to select robust document fingerprints:
        In each window of size (w = t - k + 1), select the minimum hash.
        """
        w = max(1, self.t - self.k + 1)
        if len(kgram_hashes) < w:
            return set(kgram_hashes)

        fingerprints: Set[Tuple[int, int]] = set()
        min_idx = -1

        for i in range(len(kgram_hashes) - w + 1):
            window = kgram_hashes[i:i + w]
            # Select rightmost minimum to break ties deterministically
            min_val = min(window, key=lambda x: (x[0], -x[1]))
            fingerprints.add(min_val)

        return fingerprints

    def compare_documents(self, doc1: str, doc2: str) -> Tuple[float, List[FingerprintMatch]]:
        """
        Compute Jaccard similarity between document fingerprints:
        Similarity = |FP_1 intersect FP_2| / min(|FP_1|, |FP_2|)
        """
        kg1 = self.compute_kgrams(doc1)
        kg2 = self.compute_kgrams(doc2)

        fp1 = self.winnow(kg1)
        fp2 = self.winnow(kg2)

        if not fp1 or not fp2:
            return 0.0, []

        hashes1 = {h: pos for h, pos in fp1}
        hashes2 = {h: pos for h, pos in fp2}

        common_hashes = set(hashes1.keys()) & set(hashes2.keys())
        matches = [
            FingerprintMatch(hash_value=h, pos_doc1=hashes1[h], pos_doc2=hashes2[h])
            for h in common_hashes
        ]

        # Containment metric
        similarity = len(common_hashes) / min(len(fp1), len(fp2))
        return round(similarity * 100.0, 2), matches
