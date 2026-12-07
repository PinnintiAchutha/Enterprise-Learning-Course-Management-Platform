"""Inverted Index Cross-Cohort Plagiarism Comparator."""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Set, Tuple
from collections import defaultdict
from plagiarism.winnowing_algorithm import WinnowingPlagiarismDetector


@dataclass
class DocumentFingerprintIndex:
    doc_id: str
    author_id: str
    fingerprints: Set[int]


class CrossCohortPlagiarismComparator:
    """Scalable inverted index comparator finding all matching document pairs in O(N log N)."""

    def __init__(self, k_gram: int = 15, window_size: int = 10):
        self.detector = WinnowingPlagiarismDetector(k_gram, window_size)
        self.inverted_index: Dict[int, List[str]] = defaultdict(list) # hash -> list of doc_ids
        self.documents: Dict[str, DocumentFingerprintIndex] = {}

    def index_document(self, doc_id: str, author_id: str, text: str) -> None:
        kg = self.detector.compute_kgrams(text)
        fp_pairs = self.detector.winnow(kg)
        hashes = {h for h, pos in fp_pairs}

        self.documents[doc_id] = DocumentFingerprintIndex(doc_id, author_id, hashes)
        for h in hashes:
            self.inverted_index[h].append(doc_id)

    def find_matches_for_document(self, doc_id: str, min_shared_hashes: int = 5) -> List[Tuple[str, float]]:
        """Find all existing documents that share significant fingerprints with query doc."""
        target = self.documents.get(doc_id)
        if not target:
            return []

        match_counts: Dict[str, int] = defaultdict(int)
        for h in target.fingerprints:
            for other_id in self.inverted_index[h]:
                if other_id != doc_id:
                    match_counts[other_id] += 1

        results = []
        for other_id, count in match_counts.items():
            if count >= min_shared_hashes:
                other_doc = self.documents[other_id]
                min_len = min(len(target.fingerprints), len(other_doc.fingerprints))
                sim_pct = (count / min_len * 100.0) if min_len > 0 else 0.0
                results.append((other_id, round(sim_pct, 2)))

        results.sort(key=lambda x: x[1], reverse=True)
        return results
