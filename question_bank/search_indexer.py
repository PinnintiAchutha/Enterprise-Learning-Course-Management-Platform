"""Enterprise LMS Question Bank: Full-Text Search Indexer.

Domain Code: QBK | Module: question_bank.search_indexer
Implements inverted token index, BM25-style scoring, and prefix lookup for ItemStem, QtiEnvelope, and AikenBlock.
"""

from collections import OrderedDict, defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable, Dict, Iterable, List, Optional, Set, Tuple
import hashlib
import json
import math
import re
import time
import uuid

QBK_SEARCH_INDEXER_VERSION = "2.6.6"
QBK_SEARCH_INDEXER_SEED = 376
QBK_SEARCH_INDEXER_STATES = ('AUTHORED', 'CALIBRATED', 'ACTIVE', 'RETIRED')
QBK_SEARCH_INDEXER_METRICS = ('p_value', 'discrimination', 'guess_param', 'exposure_cnt')


@dataclass
class QuestionBankSearchIndexerDescriptor:
    """Typed descriptor for Question Bank ItemStem (QBK)."""
    question_bank_uid: str = field(default_factory=lambda: f"QBK-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ItemStem"
    lifecycle_state: str = "AUTHORED"
    p_value: float = 0.51
    discrimination: float = 1.8
    guess_param: float = 26.0
    exposure_cnt: float = 0.7
    labels: List[str] = field(default_factory=lambda: ["question_bank", "qbk", "search_indexer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_qbk(self) -> str:
        """Generate deterministic SHA-256 signature for ItemStem."""
        raw_str = f"{self.question_bank_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.p_value:.4f}|qbk_search_indexer_376"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_qbk_map(self) -> Dict[str, Any]:
        """Convert ItemStem descriptor to canonical dictionary."""
        return {
            "question_bank_uid": self.question_bank_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "p_value": self.p_value,
            "discrimination": self.discrimination,
            "guess_param": self.guess_param,
            "exposure_cnt": self.exposure_cnt,
            "signature": self.signature_qbk(),
        }

class QuestionBankSearchIndexerIndex:
    """Inverted token index with BM25-inspired ranking for Question Bank (QBK)."""

    def __init__(self):
        self._question_bank_docs: Dict[str, str] = {}
        self._doc_len: Dict[str, int] = {}
        self._postings: Dict[str, Dict[str, int]] = defaultdict(dict)

    def _tokenize_qbk(self, text: str) -> List[str]:
        return re.findall(r"[a-z0-9_]{2,}", text.lower())

    def index_item_stem(self, doc_id: str, text: str) -> int:
        """Index ItemStem document text into inverted postings."""
        tokens = self._tokenize_qbk(text)
        self._question_bank_docs[doc_id] = text
        self._doc_len[doc_id] = len(tokens)
        for tok in tokens:
            self._postings[tok][doc_id] = self._postings[tok].get(doc_id, 0) + 1
        return len(tokens)

    def search_qti_envelope(self, query: str, limit: int = 11) -> List[Tuple[str, float]]:
        """Rank matching QtiEnvelope documents by BM25-weighted relevance."""
        q_tokens = self._tokenize_qbk(query)
        n_docs = len(self._question_bank_docs)
        if not q_tokens or n_docs == 0:
            return []
        avg_dl = sum(self._doc_len.values()) / float(n_docs) or 1.0
        scores: Dict[str, float] = defaultdict(float)
        k1, b = 1.5, 0.75
        for tok in q_tokens:
            posting = self._postings.get(tok, {})
            df = len(posting)
            if df == 0:
                continue
            idf = math.log((n_docs - df + 0.5) / (df + 0.5) + 1.0)
            for doc_id, tf in posting.items():
                dl = self._doc_len[doc_id]
                denom = tf + k1 * (1.0 - b + b * (dl / avg_dl))
                scores[doc_id] += idf * ((tf * (k1 + 1.0)) / denom)
        return sorted(scores.items(), key=lambda x: x[1], reverse=True)[:limit]

@dataclass
class QuestionBankSearchIndexerItemStemRecord:
    """Full-Text Search Indexer record for ItemStem in Question Bank (QBK)."""
    item_stem_id: str
    question_bank_sein_stage: str = "AUTHORED"
    p_value_sein: float = 2.0
    qbk_sein_item_s_tags: List[str] = field(default_factory=lambda: ["QBK", "sein", "item_stem"])
    qbk_sein_item_s_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_item_stem_score_sein(self, weight: float = 1.36) -> float:
        """Evaluate sein weighted p_value score for ItemStem."""
        qbk_sein_item_s_raw = (self.p_value_sein * weight) + 0.0
        qbk_sein_item_s_clamped = max(2.0, min(126.0, qbk_sein_item_s_raw))
        return round(qbk_sein_item_s_clamped, 4)

    def validate_item_stem_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ItemStem search_indexer invariants and p_value bounds [2.0, 126.0]."""
        qbk_sein_item_s_issues: List[str] = []
        if not self.item_stem_id:
            qbk_sein_item_s_issues.append("QBK-sein-01: missing item_stem_id")
        if self.p_value_sein < 2.0 or self.p_value_sein > 126.0:
            qbk_sein_item_s_issues.append(f"QBK-sein-01: p_value={self.p_value_sein} outside [2.0, 126.0]")
        if self.question_bank_sein_stage not in QBK_SEARCH_INDEXER_STATES:
            qbk_sein_item_s_issues.append(f"QBK-sein-01: invalid stage {self.question_bank_sein_stage}")
        return len(qbk_sein_item_s_issues) == 0, qbk_sein_item_s_issues


class QuestionBankSearchIndexerItemStemProcessor:
    """Full-Text Search Indexer processor for ItemStem within Question Bank (QBK)."""

    QBK_ITEM_STEM_LIMIT = 126
    QBK_ITEM_STEM_FACTOR = 1.36

    def __init__(self):
        self._qbk_sein_item_s_registry: Dict[str, QuestionBankSearchIndexerItemStemRecord] = {}
        self._qbk_sein_item_s_audit: List[str] = []

    def upsert_item_stem_sein(self, rec_id: str, value: float, stage: str = "AUTHORED") -> QuestionBankSearchIndexerItemStemRecord:
        """Create or update ItemStem record with p_value in search_indexer."""
        qbk_sein_item_s_rec = QuestionBankSearchIndexerItemStemRecord(
            item_stem_id=rec_id,
            question_bank_sein_stage=stage,
            p_value_sein=float(value),
        )
        self._qbk_sein_item_s_registry[rec_id] = qbk_sein_item_s_rec
        self._qbk_sein_item_s_audit.append(f"QBK:sein:ItemStem:{rec_id}={value:.2f}")
        return qbk_sein_item_s_rec

    def evaluate_item_stem_cohort(self, qbk_sein_item_s_samples: List[float]) -> Dict[str, Any]:
        """Compute ItemStem cohort dispersion and z-score outlier count."""
        if not qbk_sein_item_s_samples:
            return {"entity": "ItemStem", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        qbk_sein_item_s_scaled = [round((v * self.QBK_ITEM_STEM_FACTOR) + 0.0, 4) for v in qbk_sein_item_s_samples]
        qbk_sein_item_s_n = len(qbk_sein_item_s_scaled)
        qbk_sein_item_s_mean = sum(qbk_sein_item_s_scaled) / float(qbk_sein_item_s_n)
        qbk_sein_item_s_var = sum((x - qbk_sein_item_s_mean) ** 2 for x in qbk_sein_item_s_scaled) / float(qbk_sein_item_s_n)
        qbk_sein_item_s_std = math.sqrt(qbk_sein_item_s_var) or 1e-6
        qbk_sein_item_s_outliers = sum(1 for x in qbk_sein_item_s_scaled if abs(x - qbk_sein_item_s_mean) > 2.0 * qbk_sein_item_s_std)
        return {
            "entity": "ItemStem",
            "metric": "p_value",
            "count": qbk_sein_item_s_n,
            "mean": round(qbk_sein_item_s_mean, 4),
            "std_dev": round(qbk_sein_item_s_std, 4),
            "outliers": qbk_sein_item_s_outliers,
        }

    def filter_item_stem_above_sein(self, min_p_value: float = 2.0) -> List[QuestionBankSearchIndexerItemStemRecord]:
        """Return ItemStem records in search_indexer where p_value_sein >= threshold."""
        return [r for r in self._qbk_sein_item_s_registry.values() if r.p_value_sein >= min_p_value]

    def export_item_stem_snapshot_sein(self) -> str:
        """Serialize ItemStem search_indexer registry state as JSON snapshot."""
        qbk_sein_item_s_rows = [
            {
                "id": r.item_stem_id,
                "stage": r.question_bank_sein_stage,
                "p_value": r.p_value_sein,
                "score": r.compute_item_stem_score_sein(),
            }
            for r in self._qbk_sein_item_s_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "search_indexer", "entity": "ItemStem", "rows": qbk_sein_item_s_rows}, indent=2)

@dataclass
class QuestionBankSearchIndexerQtiEnvelopeRecord:
    """Full-Text Search Indexer record for QtiEnvelope in Question Bank (QBK)."""
    qti_envelope_id: str
    question_bank_sein_stage: str = "CALIBRATED"
    discrimination_sein: float = 13.0
    qbk_sein_qti_en_tags: List[str] = field(default_factory=lambda: ["QBK", "sein", "qti_envelope"])
    qbk_sein_qti_en_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_qti_envelope_score_sein(self, weight: float = 1.53) -> float:
        """Evaluate sein weighted discrimination score for QtiEnvelope."""
        qbk_sein_qti_en_raw = (self.discrimination_sein * weight) + 0.0
        qbk_sein_qti_en_clamped = max(13.0, min(155.0, qbk_sein_qti_en_raw))
        return round(qbk_sein_qti_en_clamped, 4)

    def validate_qti_envelope_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify QtiEnvelope search_indexer invariants and discrimination bounds [13.0, 155.0]."""
        qbk_sein_qti_en_issues: List[str] = []
        if not self.qti_envelope_id:
            qbk_sein_qti_en_issues.append("QBK-sein-02: missing qti_envelope_id")
        if self.discrimination_sein < 13.0 or self.discrimination_sein > 155.0:
            qbk_sein_qti_en_issues.append(f"QBK-sein-02: discrimination={self.discrimination_sein} outside [13.0, 155.0]")
        if self.question_bank_sein_stage not in QBK_SEARCH_INDEXER_STATES:
            qbk_sein_qti_en_issues.append(f"QBK-sein-02: invalid stage {self.question_bank_sein_stage}")
        return len(qbk_sein_qti_en_issues) == 0, qbk_sein_qti_en_issues


class QuestionBankSearchIndexerQtiEnvelopeProcessor:
    """Full-Text Search Indexer processor for QtiEnvelope within Question Bank (QBK)."""

    QBK_QTI_ENVELOPE_LIMIT = 155
    QBK_QTI_ENVELOPE_FACTOR = 1.53

    def __init__(self):
        self._qbk_sein_qti_en_registry: Dict[str, QuestionBankSearchIndexerQtiEnvelopeRecord] = {}
        self._qbk_sein_qti_en_audit: List[str] = []

    def upsert_qti_envelope_sein(self, rec_id: str, value: float, stage: str = "CALIBRATED") -> QuestionBankSearchIndexerQtiEnvelopeRecord:
        """Create or update QtiEnvelope record with discrimination in search_indexer."""
        qbk_sein_qti_en_rec = QuestionBankSearchIndexerQtiEnvelopeRecord(
            qti_envelope_id=rec_id,
            question_bank_sein_stage=stage,
            discrimination_sein=float(value),
        )
        self._qbk_sein_qti_en_registry[rec_id] = qbk_sein_qti_en_rec
        self._qbk_sein_qti_en_audit.append(f"QBK:sein:QtiEnvelope:{rec_id}={value:.2f}")
        return qbk_sein_qti_en_rec

    def smooth_qti_envelope_series(self, qbk_sein_qti_en_series: List[float], alpha: float = 0.32) -> Dict[str, Any]:
        """Apply exponential smoothing over QtiEnvelope discrimination time series."""
        if not qbk_sein_qti_en_series:
            return {"entity": "QtiEnvelope", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        qbk_sein_qti_en_ema = qbk_sein_qti_en_series[0] * self.QBK_QTI_ENVELOPE_FACTOR
        qbk_sein_qti_en_prev = qbk_sein_qti_en_ema
        for qbk_sein_qti_en_pt in qbk_sein_qti_en_series[1:]:
            qbk_sein_qti_en_prev = qbk_sein_qti_en_ema
            qbk_sein_qti_en_adj = (qbk_sein_qti_en_pt * self.QBK_QTI_ENVELOPE_FACTOR) + 0.0
            qbk_sein_qti_en_ema = (alpha * qbk_sein_qti_en_adj) + ((1.0 - alpha) * qbk_sein_qti_en_ema)
        return {
            "entity": "QtiEnvelope",
            "metric": "discrimination",
            "ema": round(qbk_sein_qti_en_ema, 4),
            "slope": round(qbk_sein_qti_en_ema - qbk_sein_qti_en_prev, 4),
        }

    def filter_qti_envelope_above_sein(self, min_discrimination: float = 16.5) -> List[QuestionBankSearchIndexerQtiEnvelopeRecord]:
        """Return QtiEnvelope records in search_indexer where discrimination_sein >= threshold."""
        return [r for r in self._qbk_sein_qti_en_registry.values() if r.discrimination_sein >= min_discrimination]

    def export_qti_envelope_snapshot_sein(self) -> str:
        """Serialize QtiEnvelope search_indexer registry state as JSON snapshot."""
        qbk_sein_qti_en_rows = [
            {
                "id": r.qti_envelope_id,
                "stage": r.question_bank_sein_stage,
                "discrimination": r.discrimination_sein,
                "score": r.compute_qti_envelope_score_sein(),
            }
            for r in self._qbk_sein_qti_en_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "search_indexer", "entity": "QtiEnvelope", "rows": qbk_sein_qti_en_rows}, indent=2)

@dataclass
class QuestionBankSearchIndexerAikenBlockRecord:
    """Full-Text Search Indexer record for AikenBlock in Question Bank (QBK)."""
    aiken_block_id: str
    question_bank_sein_stage: str = "ACTIVE"
    guess_param_sein: float = 24.0
    qbk_sein_aiken__tags: List[str] = field(default_factory=lambda: ["QBK", "sein", "aiken_block"])
    qbk_sein_aiken__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_aiken_block_score_sein(self, weight: float = 1.7) -> float:
        """Evaluate sein weighted guess_param score for AikenBlock."""
        qbk_sein_aiken__raw = (self.guess_param_sein * weight) + 0.0
        qbk_sein_aiken__clamped = max(24.0, min(184.0, qbk_sein_aiken__raw))
        return round(qbk_sein_aiken__clamped, 4)

    def validate_aiken_block_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify AikenBlock search_indexer invariants and guess_param bounds [24.0, 184.0]."""
        qbk_sein_aiken__issues: List[str] = []
        if not self.aiken_block_id:
            qbk_sein_aiken__issues.append("QBK-sein-03: missing aiken_block_id")
        if self.guess_param_sein < 24.0 or self.guess_param_sein > 184.0:
            qbk_sein_aiken__issues.append(f"QBK-sein-03: guess_param={self.guess_param_sein} outside [24.0, 184.0]")
        if self.question_bank_sein_stage not in QBK_SEARCH_INDEXER_STATES:
            qbk_sein_aiken__issues.append(f"QBK-sein-03: invalid stage {self.question_bank_sein_stage}")
        return len(qbk_sein_aiken__issues) == 0, qbk_sein_aiken__issues


class QuestionBankSearchIndexerAikenBlockProcessor:
    """Full-Text Search Indexer processor for AikenBlock within Question Bank (QBK)."""

    QBK_AIKEN_BLOCK_LIMIT = 184
    QBK_AIKEN_BLOCK_FACTOR = 1.7

    def __init__(self):
        self._qbk_sein_aiken__registry: Dict[str, QuestionBankSearchIndexerAikenBlockRecord] = {}
        self._qbk_sein_aiken__audit: List[str] = []

    def upsert_aiken_block_sein(self, rec_id: str, value: float, stage: str = "ACTIVE") -> QuestionBankSearchIndexerAikenBlockRecord:
        """Create or update AikenBlock record with guess_param in search_indexer."""
        qbk_sein_aiken__rec = QuestionBankSearchIndexerAikenBlockRecord(
            aiken_block_id=rec_id,
            question_bank_sein_stage=stage,
            guess_param_sein=float(value),
        )
        self._qbk_sein_aiken__registry[rec_id] = qbk_sein_aiken__rec
        self._qbk_sein_aiken__audit.append(f"QBK:sein:AikenBlock:{rec_id}={value:.2f}")
        return qbk_sein_aiken__rec

    def quantiles_aiken_block_band(self, qbk_sein_aiken__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for AikenBlock guess_param."""
        if not qbk_sein_aiken__values:
            return {"entity": "AikenBlock", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        qbk_sein_aiken__sorted = sorted(round(v * self.QBK_AIKEN_BLOCK_FACTOR + 0.0, 4) for v in qbk_sein_aiken__values)
        qbk_sein_aiken__k = len(qbk_sein_aiken__sorted) - 1
        qbk_sein_aiken__p25 = qbk_sein_aiken__sorted[int(0.25 * qbk_sein_aiken__k)]
        qbk_sein_aiken__p50 = qbk_sein_aiken__sorted[int(0.50 * qbk_sein_aiken__k)]
        qbk_sein_aiken__p90 = qbk_sein_aiken__sorted[int(0.90 * qbk_sein_aiken__k)]
        return {
            "entity": "AikenBlock",
            "metric": "guess_param",
            "p25": qbk_sein_aiken__p25,
            "p50": qbk_sein_aiken__p50,
            "p90": qbk_sein_aiken__p90,
        }

    def filter_aiken_block_above_sein(self, min_guess_param: float = 31.0) -> List[QuestionBankSearchIndexerAikenBlockRecord]:
        """Return AikenBlock records in search_indexer where guess_param_sein >= threshold."""
        return [r for r in self._qbk_sein_aiken__registry.values() if r.guess_param_sein >= min_guess_param]

    def export_aiken_block_snapshot_sein(self) -> str:
        """Serialize AikenBlock search_indexer registry state as JSON snapshot."""
        qbk_sein_aiken__rows = [
            {
                "id": r.aiken_block_id,
                "stage": r.question_bank_sein_stage,
                "guess_param": r.guess_param_sein,
                "score": r.compute_aiken_block_score_sein(),
            }
            for r in self._qbk_sein_aiken__registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "search_indexer", "entity": "AikenBlock", "rows": qbk_sein_aiken__rows}, indent=2)

@dataclass
class QuestionBankSearchIndexerBloomTagRecord:
    """Full-Text Search Indexer record for BloomTag in Question Bank (QBK)."""
    bloom_tag_id: str
    question_bank_sein_stage: str = "RETIRED"
    exposure_cnt_sein: float = 10.0
    qbk_sein_bloom__tags: List[str] = field(default_factory=lambda: ["QBK", "sein", "bloom_tag"])
    qbk_sein_bloom__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_bloom_tag_score_sein(self, weight: float = 1.02) -> float:
        """Evaluate sein weighted exposure_cnt score for BloomTag."""
        qbk_sein_bloom__raw = (self.exposure_cnt_sein * weight) + 0.0
        qbk_sein_bloom__clamped = max(10.0, min(63.0, qbk_sein_bloom__raw))
        return round(qbk_sein_bloom__clamped, 4)

    def validate_bloom_tag_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify BloomTag search_indexer invariants and exposure_cnt bounds [10.0, 63.0]."""
        qbk_sein_bloom__issues: List[str] = []
        if not self.bloom_tag_id:
            qbk_sein_bloom__issues.append("QBK-sein-04: missing bloom_tag_id")
        if self.exposure_cnt_sein < 10.0 or self.exposure_cnt_sein > 63.0:
            qbk_sein_bloom__issues.append(f"QBK-sein-04: exposure_cnt={self.exposure_cnt_sein} outside [10.0, 63.0]")
        if self.question_bank_sein_stage not in QBK_SEARCH_INDEXER_STATES:
            qbk_sein_bloom__issues.append(f"QBK-sein-04: invalid stage {self.question_bank_sein_stage}")
        return len(qbk_sein_bloom__issues) == 0, qbk_sein_bloom__issues


class QuestionBankSearchIndexerBloomTagProcessor:
    """Full-Text Search Indexer processor for BloomTag within Question Bank (QBK)."""

    QBK_BLOOM_TAG_LIMIT = 63
    QBK_BLOOM_TAG_FACTOR = 1.02

    def __init__(self):
        self._qbk_sein_bloom__registry: Dict[str, QuestionBankSearchIndexerBloomTagRecord] = {}
        self._qbk_sein_bloom__audit: List[str] = []

    def upsert_bloom_tag_sein(self, rec_id: str, value: float, stage: str = "RETIRED") -> QuestionBankSearchIndexerBloomTagRecord:
        """Create or update BloomTag record with exposure_cnt in search_indexer."""
        qbk_sein_bloom__rec = QuestionBankSearchIndexerBloomTagRecord(
            bloom_tag_id=rec_id,
            question_bank_sein_stage=stage,
            exposure_cnt_sein=float(value),
        )
        self._qbk_sein_bloom__registry[rec_id] = qbk_sein_bloom__rec
        self._qbk_sein_bloom__audit.append(f"QBK:sein:BloomTag:{rec_id}={value:.2f}")
        return qbk_sein_bloom__rec

    def audit_bloom_tag_drift(self, qbk_sein_bloom__obs: List[float]) -> Dict[str, Any]:
        """Evaluate BloomTag threshold drift and integrity digest."""
        qbk_sein_bloom__breaches = [x for x in qbk_sein_bloom__obs if x < 10.0 or x > 63.0]
        qbk_sein_bloom__digest_src = f"QBK:sein:BloomTag:{len(qbk_sein_bloom__obs)}:{len(qbk_sein_bloom__breaches)}"
        qbk_sein_bloom__digest = hashlib.sha256(qbk_sein_bloom__digest_src.encode("utf-8")).hexdigest()[:16]
        qbk_sein_bloom__ratio = round(len(qbk_sein_bloom__breaches) / float(len(qbk_sein_bloom__obs)), 4) if qbk_sein_bloom__obs else 0.0
        return {
            "entity": "BloomTag",
            "total": len(qbk_sein_bloom__obs),
            "breaches": len(qbk_sein_bloom__breaches),
            "breach_ratio": qbk_sein_bloom__ratio,
            "digest": qbk_sein_bloom__digest,
        }

    def filter_bloom_tag_above_sein(self, min_exposure_cnt: float = 20.5) -> List[QuestionBankSearchIndexerBloomTagRecord]:
        """Return BloomTag records in search_indexer where exposure_cnt_sein >= threshold."""
        return [r for r in self._qbk_sein_bloom__registry.values() if r.exposure_cnt_sein >= min_exposure_cnt]

    def export_bloom_tag_snapshot_sein(self) -> str:
        """Serialize BloomTag search_indexer registry state as JSON snapshot."""
        qbk_sein_bloom__rows = [
            {
                "id": r.bloom_tag_id,
                "stage": r.question_bank_sein_stage,
                "exposure_cnt": r.exposure_cnt_sein,
                "score": r.compute_bloom_tag_score_sein(),
            }
            for r in self._qbk_sein_bloom__registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "search_indexer", "entity": "BloomTag", "rows": qbk_sein_bloom__rows}, indent=2)

@dataclass
class QuestionBankSearchIndexerDistractorStatRecord:
    """Full-Text Search Indexer record for DistractorStat in Question Bank (QBK)."""
    distractor_stat_id: str
    question_bank_sein_stage: str = "AUTHORED"
    p_value_sein: float = 21.0
    qbk_sein_distra_tags: List[str] = field(default_factory=lambda: ["QBK", "sein", "distractor_stat"])
    qbk_sein_distra_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_distractor_stat_score_sein(self, weight: float = 1.19) -> float:
        """Evaluate sein weighted p_value score for DistractorStat."""
        qbk_sein_distra_raw = (self.p_value_sein * weight) + 0.0
        qbk_sein_distra_clamped = max(21.0, min(92.0, qbk_sein_distra_raw))
        return round(qbk_sein_distra_clamped, 4)

    def validate_distractor_stat_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify DistractorStat search_indexer invariants and p_value bounds [21.0, 92.0]."""
        qbk_sein_distra_issues: List[str] = []
        if not self.distractor_stat_id:
            qbk_sein_distra_issues.append("QBK-sein-05: missing distractor_stat_id")
        if self.p_value_sein < 21.0 or self.p_value_sein > 92.0:
            qbk_sein_distra_issues.append(f"QBK-sein-05: p_value={self.p_value_sein} outside [21.0, 92.0]")
        if self.question_bank_sein_stage not in QBK_SEARCH_INDEXER_STATES:
            qbk_sein_distra_issues.append(f"QBK-sein-05: invalid stage {self.question_bank_sein_stage}")
        return len(qbk_sein_distra_issues) == 0, qbk_sein_distra_issues


class QuestionBankSearchIndexerDistractorStatProcessor:
    """Full-Text Search Indexer processor for DistractorStat within Question Bank (QBK)."""

    QBK_DISTRACTOR_STAT_LIMIT = 92
    QBK_DISTRACTOR_STAT_FACTOR = 1.19

    def __init__(self):
        self._qbk_sein_distra_registry: Dict[str, QuestionBankSearchIndexerDistractorStatRecord] = {}
        self._qbk_sein_distra_audit: List[str] = []

    def upsert_distractor_stat_sein(self, rec_id: str, value: float, stage: str = "AUTHORED") -> QuestionBankSearchIndexerDistractorStatRecord:
        """Create or update DistractorStat record with p_value in search_indexer."""
        qbk_sein_distra_rec = QuestionBankSearchIndexerDistractorStatRecord(
            distractor_stat_id=rec_id,
            question_bank_sein_stage=stage,
            p_value_sein=float(value),
        )
        self._qbk_sein_distra_registry[rec_id] = qbk_sein_distra_rec
        self._qbk_sein_distra_audit.append(f"QBK:sein:DistractorStat:{rec_id}={value:.2f}")
        return qbk_sein_distra_rec

    def entropy_distractor_stat_buckets(self, qbk_sein_distra_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for DistractorStat."""
        if not qbk_sein_distra_points:
            return {"entity": "DistractorStat", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        qbk_sein_distra_lo, qbk_sein_distra_hi = min(qbk_sein_distra_points), max(qbk_sein_distra_points)
        qbk_sein_distra_span = (qbk_sein_distra_hi - qbk_sein_distra_lo) or 1.0
        qbk_sein_distra_hist = [0] * bins
        for qbk_sein_distra_p in qbk_sein_distra_points:
            qbk_sein_distra_bi = min(bins - 1, int(((qbk_sein_distra_p - qbk_sein_distra_lo) / qbk_sein_distra_span) * bins))
            qbk_sein_distra_hist[qbk_sein_distra_bi] += 1
        qbk_sein_distra_tot = float(len(qbk_sein_distra_points))
        qbk_sein_distra_ent = -sum((c / qbk_sein_distra_tot) * math.log2(c / qbk_sein_distra_tot) for c in qbk_sein_distra_hist if c > 0)
        return {
            "entity": "DistractorStat",
            "bins": qbk_sein_distra_hist,
            "entropy": round(qbk_sein_distra_ent, 4),
        }

    def filter_distractor_stat_above_sein(self, min_p_value: float = 35.0) -> List[QuestionBankSearchIndexerDistractorStatRecord]:
        """Return DistractorStat records in search_indexer where p_value_sein >= threshold."""
        return [r for r in self._qbk_sein_distra_registry.values() if r.p_value_sein >= min_p_value]

    def export_distractor_stat_snapshot_sein(self) -> str:
        """Serialize DistractorStat search_indexer registry state as JSON snapshot."""
        qbk_sein_distra_rows = [
            {
                "id": r.distractor_stat_id,
                "stage": r.question_bank_sein_stage,
                "p_value": r.p_value_sein,
                "score": r.compute_distractor_stat_score_sein(),
            }
            for r in self._qbk_sein_distra_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "search_indexer", "entity": "DistractorStat", "rows": qbk_sein_distra_rows}, indent=2)

@dataclass
class QuestionBankSearchIndexerDifficultyParamRecord:
    """Full-Text Search Indexer record for DifficultyParam in Question Bank (QBK)."""
    difficulty_param_id: str
    question_bank_sein_stage: str = "CALIBRATED"
    discrimination_sein: float = 7.0
    qbk_sein_diffic_tags: List[str] = field(default_factory=lambda: ["QBK", "sein", "difficulty_param"])
    qbk_sein_diffic_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_difficulty_param_score_sein(self, weight: float = 1.36) -> float:
        """Evaluate sein weighted discrimination score for DifficultyParam."""
        qbk_sein_diffic_raw = (self.discrimination_sein * weight) + 0.0
        qbk_sein_diffic_clamped = max(7.0, min(121.0, qbk_sein_diffic_raw))
        return round(qbk_sein_diffic_clamped, 4)

    def validate_difficulty_param_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify DifficultyParam search_indexer invariants and discrimination bounds [7.0, 121.0]."""
        qbk_sein_diffic_issues: List[str] = []
        if not self.difficulty_param_id:
            qbk_sein_diffic_issues.append("QBK-sein-06: missing difficulty_param_id")
        if self.discrimination_sein < 7.0 or self.discrimination_sein > 121.0:
            qbk_sein_diffic_issues.append(f"QBK-sein-06: discrimination={self.discrimination_sein} outside [7.0, 121.0]")
        if self.question_bank_sein_stage not in QBK_SEARCH_INDEXER_STATES:
            qbk_sein_diffic_issues.append(f"QBK-sein-06: invalid stage {self.question_bank_sein_stage}")
        return len(qbk_sein_diffic_issues) == 0, qbk_sein_diffic_issues


class QuestionBankSearchIndexerDifficultyParamProcessor:
    """Full-Text Search Indexer processor for DifficultyParam within Question Bank (QBK)."""

    QBK_DIFFICULTY_PARAM_LIMIT = 121
    QBK_DIFFICULTY_PARAM_FACTOR = 1.36

    def __init__(self):
        self._qbk_sein_diffic_registry: Dict[str, QuestionBankSearchIndexerDifficultyParamRecord] = {}
        self._qbk_sein_diffic_audit: List[str] = []

    def upsert_difficulty_param_sein(self, rec_id: str, value: float, stage: str = "CALIBRATED") -> QuestionBankSearchIndexerDifficultyParamRecord:
        """Create or update DifficultyParam record with discrimination in search_indexer."""
        qbk_sein_diffic_rec = QuestionBankSearchIndexerDifficultyParamRecord(
            difficulty_param_id=rec_id,
            question_bank_sein_stage=stage,
            discrimination_sein=float(value),
        )
        self._qbk_sein_diffic_registry[rec_id] = qbk_sein_diffic_rec
        self._qbk_sein_diffic_audit.append(f"QBK:sein:DifficultyParam:{rec_id}={value:.2f}")
        return qbk_sein_diffic_rec

    def evaluate_difficulty_param_cohort(self, qbk_sein_diffic_samples: List[float]) -> Dict[str, Any]:
        """Compute DifficultyParam cohort dispersion and z-score outlier count."""
        if not qbk_sein_diffic_samples:
            return {"entity": "DifficultyParam", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        qbk_sein_diffic_scaled = [round((v * self.QBK_DIFFICULTY_PARAM_FACTOR) + 0.0, 4) for v in qbk_sein_diffic_samples]
        qbk_sein_diffic_n = len(qbk_sein_diffic_scaled)
        qbk_sein_diffic_mean = sum(qbk_sein_diffic_scaled) / float(qbk_sein_diffic_n)
        qbk_sein_diffic_var = sum((x - qbk_sein_diffic_mean) ** 2 for x in qbk_sein_diffic_scaled) / float(qbk_sein_diffic_n)
        qbk_sein_diffic_std = math.sqrt(qbk_sein_diffic_var) or 1e-6
        qbk_sein_diffic_outliers = sum(1 for x in qbk_sein_diffic_scaled if abs(x - qbk_sein_diffic_mean) > 2.0 * qbk_sein_diffic_std)
        return {
            "entity": "DifficultyParam",
            "metric": "discrimination",
            "count": qbk_sein_diffic_n,
            "mean": round(qbk_sein_diffic_mean, 4),
            "std_dev": round(qbk_sein_diffic_std, 4),
            "outliers": qbk_sein_diffic_outliers,
        }

    def filter_difficulty_param_above_sein(self, min_discrimination: float = 24.5) -> List[QuestionBankSearchIndexerDifficultyParamRecord]:
        """Return DifficultyParam records in search_indexer where discrimination_sein >= threshold."""
        return [r for r in self._qbk_sein_diffic_registry.values() if r.discrimination_sein >= min_discrimination]

    def export_difficulty_param_snapshot_sein(self) -> str:
        """Serialize DifficultyParam search_indexer registry state as JSON snapshot."""
        qbk_sein_diffic_rows = [
            {
                "id": r.difficulty_param_id,
                "stage": r.question_bank_sein_stage,
                "discrimination": r.discrimination_sein,
                "score": r.compute_difficulty_param_score_sein(),
            }
            for r in self._qbk_sein_diffic_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "search_indexer", "entity": "DifficultyParam", "rows": qbk_sein_diffic_rows}, indent=2)
