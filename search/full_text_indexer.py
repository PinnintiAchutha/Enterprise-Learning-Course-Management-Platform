"""In-Memory BM25 and Inverted Index Full-Text Search Engine."""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Set, Tuple
from collections import defaultdict
import math
import re


@dataclass
class SearchDocument:
    doc_id: str
    doc_type: str  # "course", "lesson", "discussion", "assignment"
    title: str
    content: str
    url_route: str
    metadata: Dict[str, Any] = field(default_factory=dict)


class BM25SearchEngine:
    """Okapi BM25 Ranking Algorithm for curriculum search."""

    def __init__(self, k1: float = 1.5, b: float = 0.75):
        self.k1 = k1
        self.b = b
        self.documents: Dict[str, SearchDocument] = {}
        self.inverted_index: Dict[str, List[str]] = defaultdict(list)
        self.doc_lengths: Dict[str, int] = {}
        self.avg_doc_length: float = 0.0

    def tokenize(self, text: str) -> List[str]:
        return [w.lower() for w in re.findall(r'\b[a-zA-Z0-9_]+\b', text) if len(w) > 1]

    def index_document(self, doc: SearchDocument) -> None:
        self.documents[doc.doc_id] = doc
        tokens = self.tokenize(f"{doc.title} {doc.content}")
        self.doc_lengths[doc.doc_id] = len(tokens)

        total_len = sum(self.doc_lengths.values())
        self.avg_doc_length = total_len / len(self.doc_lengths) if self.doc_lengths else 0.0

        for tok in set(tokens):
            self.inverted_index[tok].append(doc.doc_id)

    def search(self, query: str, limit: int = 10) -> List[Tuple[SearchDocument, float]]:
        query_tokens = self.tokenize(query)
        if not query_tokens or not self.documents:
            return []

        n_docs = len(self.documents)
        scores: Dict[str, float] = defaultdict(float)

        for q_term in query_tokens:
            posting_list = self.inverted_index.get(q_term, [])
            df = len(posting_list)
            if df == 0:
                continue

            # IDF
            idf = math.log((n_docs - df + 0.5) / (df + 0.5) + 1.0)

            for doc_id in posting_list:
                doc = self.documents[doc_id]
                tokens = self.tokenize(f"{doc.title} {doc.content}")
                tf = tokens.count(q_term)
                dl = self.doc_lengths[doc_id]

                numerator = tf * (self.k1 + 1.0)
                denominator = tf + self.k1 * (1.0 - self.b + self.b * (dl / (self.avg_doc_length or 1.0)))
                scores[doc_id] += idf * (numerator / denominator)

        sorted_docs = sorted(scores.items(), key=lambda x: x[1], reverse=True)[:limit]
        return [(self.documents[doc_id], round(score, 4)) for doc_id, score in sorted_docs]
