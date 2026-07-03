"""N-Gram Tokenization, Cosine TF-IDF, and Jaccard Document Comparator."""

from dataclasses import dataclass
from typing import Any, Dict, List, Set, Tuple
import math
import re


class NGramDocumentComparator:
    """Computes multi-scale token and character n-gram similarities."""

    @classmethod
    def extract_word_ngrams(cls, text: str, n: int = 3) -> List[str]:
        words = re.findall(r'\b[a-zA-Z_][a-zA-Z0-9_]*\b', text.lower())
        if len(words) < n:
            return []
        return [" ".join(words[i:i+n]) for i in range(len(words) - n + 1)]

    @classmethod
    def jaccard_similarity(cls, doc1: str, doc2: str, n: int = 3) -> float:
        set1 = set(cls.extract_word_ngrams(doc1, n))
        set2 = set(cls.extract_word_ngrams(doc2, n))
        if not set1 or not set2:
            return 0.0
        intersection = len(set1 & set2)
        union = len(set1 | set2)
        return round((intersection / union) * 100.0, 2)

    @classmethod
    def cosine_tfidf_similarity(cls, doc1: str, doc2: str) -> float:
        words1 = re.findall(r'\b[a-zA-Z_][a-zA-Z0-9_]*\b', doc1.lower())
        words2 = re.findall(r'\b[a-zA-Z_][a-zA-Z0-9_]*\b', doc2.lower())

        tf1: Dict[str, int] = {}
        for w in words1:
            tf1[w] = tf1.get(w, 0) + 1

        tf2: Dict[str, int] = {}
        for w in words2:
            tf2[w] = tf2.get(w, 0) + 1

        all_words = set(tf1.keys()) | set(tf2.keys())
        if not all_words:
            return 0.0

        dot_product = sum(tf1.get(w, 0) * tf2.get(w, 0) for w in all_words)
        norm1 = math.sqrt(sum(v ** 2 for v in tf1.values()))
        norm2 = math.sqrt(sum(v ** 2 for v in tf2.values()))

        if norm1 == 0.0 or norm2 == 0.0:
            return 0.0

        cosine = dot_product / (norm1 * norm2)
        return round(cosine * 100.0, 2)
