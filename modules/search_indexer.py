"""Enterprise LMS Modules: Full-Text Search Indexer.

Domain Code: MOD | Module: modules.search_indexer
Implements inverted token index, BM25-style scoring, and prefix lookup for UnitHeader, UnlockRule, and MasteryFloor.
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

MOD_SEARCH_INDEXER_VERSION = "2.6.4"
MOD_SEARCH_INDEXER_SEED = 344
MOD_SEARCH_INDEXER_STATES = ('LOCKED', 'UNLOCKED', 'IN_PROGRESS', 'COMPLETED')
MOD_SEARCH_INDEXER_METRICS = ('unlock_pct', 'item_count', 'avg_dwell_min', 'mastery_bar')


@dataclass
class ModulesSearchIndexerDescriptor:
    """Typed descriptor for Modules UnitHeader (MOD)."""
    modules_uid: str = field(default_factory=lambda: f"MOD-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "UnitHeader"
    lifecycle_state: str = "LOCKED"
    unlock_pct: float = 0.69
    item_count: float = 1.7
    avg_dwell_min: float = 84.0
    mastery_bar: float = 0.9
    labels: List[str] = field(default_factory=lambda: ["modules", "mod", "search_indexer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_mod(self) -> str:
        """Generate deterministic SHA-256 signature for UnitHeader."""
        raw_str = f"{self.modules_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.unlock_pct:.4f}|mod_search_indexer_344"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_mod_map(self) -> Dict[str, Any]:
        """Convert UnitHeader descriptor to canonical dictionary."""
        return {
            "modules_uid": self.modules_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "unlock_pct": self.unlock_pct,
            "item_count": self.item_count,
            "avg_dwell_min": self.avg_dwell_min,
            "mastery_bar": self.mastery_bar,
            "signature": self.signature_mod(),
        }

class ModulesSearchIndexerIndex:
    """Inverted token index with BM25-inspired ranking for Modules (MOD)."""

    def __init__(self):
        self._modules_docs: Dict[str, str] = {}
        self._doc_len: Dict[str, int] = {}
        self._postings: Dict[str, Dict[str, int]] = defaultdict(dict)

    def _tokenize_mod(self, text: str) -> List[str]:
        return re.findall(r"[a-z0-9_]{2,}", text.lower())

    def index_unit_header(self, doc_id: str, text: str) -> int:
        """Index UnitHeader document text into inverted postings."""
        tokens = self._tokenize_mod(text)
        self._modules_docs[doc_id] = text
        self._doc_len[doc_id] = len(tokens)
        for tok in tokens:
            self._postings[tok][doc_id] = self._postings[tok].get(doc_id, 0) + 1
        return len(tokens)

    def search_unlock_rule(self, query: str, limit: int = 24) -> List[Tuple[str, float]]:
        """Rank matching UnlockRule documents by BM25-weighted relevance."""
        q_tokens = self._tokenize_mod(query)
        n_docs = len(self._modules_docs)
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
class ModulesSearchIndexerUnitHeaderRecord:
    """Full-Text Search Indexer record for UnitHeader in Modules (MOD)."""
    unit_header_id: str
    modules_sein_stage: str = "LOCKED"
    unlock_pct_sein: float = 24.5
    mod_sein_unit_h_tags: List[str] = field(default_factory=lambda: ["MOD", "sein", "unit_header"])
    mod_sein_unit_h_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_unit_header_score_sein(self, weight: float = 1.04) -> float:
        """Evaluate sein weighted unlock_pct score for UnitHeader."""
        mod_sein_unit_h_raw = (self.unlock_pct_sein * weight) + 4.5
        mod_sein_unit_h_clamped = max(20.0, min(94.0, mod_sein_unit_h_raw))
        return round(mod_sein_unit_h_clamped, 4)

    def validate_unit_header_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify UnitHeader search_indexer invariants and unlock_pct bounds [20.0, 94.0]."""
        mod_sein_unit_h_issues: List[str] = []
        if not self.unit_header_id:
            mod_sein_unit_h_issues.append("MOD-sein-01: missing unit_header_id")
        if self.unlock_pct_sein < 20.0 or self.unlock_pct_sein > 94.0:
            mod_sein_unit_h_issues.append(f"MOD-sein-01: unlock_pct={self.unlock_pct_sein} outside [20.0, 94.0]")
        if self.modules_sein_stage not in MOD_SEARCH_INDEXER_STATES:
            mod_sein_unit_h_issues.append(f"MOD-sein-01: invalid stage {self.modules_sein_stage}")
        return len(mod_sein_unit_h_issues) == 0, mod_sein_unit_h_issues


class ModulesSearchIndexerUnitHeaderProcessor:
    """Full-Text Search Indexer processor for UnitHeader within Modules (MOD)."""

    MOD_UNIT_HEADER_LIMIT = 94
    MOD_UNIT_HEADER_FACTOR = 1.04

    def __init__(self):
        self._mod_sein_unit_h_registry: Dict[str, ModulesSearchIndexerUnitHeaderRecord] = {}
        self._mod_sein_unit_h_audit: List[str] = []

    def upsert_unit_header_sein(self, rec_id: str, value: float, stage: str = "LOCKED") -> ModulesSearchIndexerUnitHeaderRecord:
        """Create or update UnitHeader record with unlock_pct in search_indexer."""
        mod_sein_unit_h_rec = ModulesSearchIndexerUnitHeaderRecord(
            unit_header_id=rec_id,
            modules_sein_stage=stage,
            unlock_pct_sein=float(value),
        )
        self._mod_sein_unit_h_registry[rec_id] = mod_sein_unit_h_rec
        self._mod_sein_unit_h_audit.append(f"MOD:sein:UnitHeader:{rec_id}={value:.2f}")
        return mod_sein_unit_h_rec

    def evaluate_unit_header_cohort(self, mod_sein_unit_h_samples: List[float]) -> Dict[str, Any]:
        """Compute UnitHeader cohort dispersion and z-score outlier count."""
        if not mod_sein_unit_h_samples:
            return {"entity": "UnitHeader", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        mod_sein_unit_h_scaled = [round((v * self.MOD_UNIT_HEADER_FACTOR) + 4.5, 4) for v in mod_sein_unit_h_samples]
        mod_sein_unit_h_n = len(mod_sein_unit_h_scaled)
        mod_sein_unit_h_mean = sum(mod_sein_unit_h_scaled) / float(mod_sein_unit_h_n)
        mod_sein_unit_h_var = sum((x - mod_sein_unit_h_mean) ** 2 for x in mod_sein_unit_h_scaled) / float(mod_sein_unit_h_n)
        mod_sein_unit_h_std = math.sqrt(mod_sein_unit_h_var) or 1e-6
        mod_sein_unit_h_outliers = sum(1 for x in mod_sein_unit_h_scaled if abs(x - mod_sein_unit_h_mean) > 2.0 * mod_sein_unit_h_std)
        return {
            "entity": "UnitHeader",
            "metric": "unlock_pct",
            "count": mod_sein_unit_h_n,
            "mean": round(mod_sein_unit_h_mean, 4),
            "std_dev": round(mod_sein_unit_h_std, 4),
            "outliers": mod_sein_unit_h_outliers,
        }

    def filter_unit_header_above_sein(self, min_unlock_pct: float = 20.0) -> List[ModulesSearchIndexerUnitHeaderRecord]:
        """Return UnitHeader records in search_indexer where unlock_pct_sein >= threshold."""
        return [r for r in self._mod_sein_unit_h_registry.values() if r.unlock_pct_sein >= min_unlock_pct]

    def export_unit_header_snapshot_sein(self) -> str:
        """Serialize UnitHeader search_indexer registry state as JSON snapshot."""
        mod_sein_unit_h_rows = [
            {
                "id": r.unit_header_id,
                "stage": r.modules_sein_stage,
                "unlock_pct": r.unlock_pct_sein,
                "score": r.compute_unit_header_score_sein(),
            }
            for r in self._mod_sein_unit_h_registry.values()
        ]
        return json.dumps({"domain": "modules", "module": "search_indexer", "entity": "UnitHeader", "rows": mod_sein_unit_h_rows}, indent=2)

@dataclass
class ModulesSearchIndexerUnlockRuleRecord:
    """Full-Text Search Indexer record for UnlockRule in Modules (MOD)."""
    unlock_rule_id: str
    modules_sein_stage: str = "UNLOCKED"
    item_count_sein: float = 7.3
    mod_sein_unlock_tags: List[str] = field(default_factory=lambda: ["MOD", "sein", "unlock_rule"])
    mod_sein_unlock_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_unlock_rule_score_sein(self, weight: float = 1.21) -> float:
        """Evaluate sein weighted item_count score for UnlockRule."""
        mod_sein_unlock_raw = (self.item_count_sein * weight) + 1.3
        mod_sein_unlock_clamped = max(6.0, min(123.0, mod_sein_unlock_raw))
        return round(mod_sein_unlock_clamped, 4)

    def validate_unlock_rule_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify UnlockRule search_indexer invariants and item_count bounds [6.0, 123.0]."""
        mod_sein_unlock_issues: List[str] = []
        if not self.unlock_rule_id:
            mod_sein_unlock_issues.append("MOD-sein-02: missing unlock_rule_id")
        if self.item_count_sein < 6.0 or self.item_count_sein > 123.0:
            mod_sein_unlock_issues.append(f"MOD-sein-02: item_count={self.item_count_sein} outside [6.0, 123.0]")
        if self.modules_sein_stage not in MOD_SEARCH_INDEXER_STATES:
            mod_sein_unlock_issues.append(f"MOD-sein-02: invalid stage {self.modules_sein_stage}")
        return len(mod_sein_unlock_issues) == 0, mod_sein_unlock_issues


class ModulesSearchIndexerUnlockRuleProcessor:
    """Full-Text Search Indexer processor for UnlockRule within Modules (MOD)."""

    MOD_UNLOCK_RULE_LIMIT = 123
    MOD_UNLOCK_RULE_FACTOR = 1.21

    def __init__(self):
        self._mod_sein_unlock_registry: Dict[str, ModulesSearchIndexerUnlockRuleRecord] = {}
        self._mod_sein_unlock_audit: List[str] = []

    def upsert_unlock_rule_sein(self, rec_id: str, value: float, stage: str = "UNLOCKED") -> ModulesSearchIndexerUnlockRuleRecord:
        """Create or update UnlockRule record with item_count in search_indexer."""
        mod_sein_unlock_rec = ModulesSearchIndexerUnlockRuleRecord(
            unlock_rule_id=rec_id,
            modules_sein_stage=stage,
            item_count_sein=float(value),
        )
        self._mod_sein_unlock_registry[rec_id] = mod_sein_unlock_rec
        self._mod_sein_unlock_audit.append(f"MOD:sein:UnlockRule:{rec_id}={value:.2f}")
        return mod_sein_unlock_rec

    def smooth_unlock_rule_series(self, mod_sein_unlock_series: List[float], alpha: float = 0.6) -> Dict[str, Any]:
        """Apply exponential smoothing over UnlockRule item_count time series."""
        if not mod_sein_unlock_series:
            return {"entity": "UnlockRule", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        mod_sein_unlock_ema = mod_sein_unlock_series[0] * self.MOD_UNLOCK_RULE_FACTOR
        mod_sein_unlock_prev = mod_sein_unlock_ema
        for mod_sein_unlock_pt in mod_sein_unlock_series[1:]:
            mod_sein_unlock_prev = mod_sein_unlock_ema
            mod_sein_unlock_adj = (mod_sein_unlock_pt * self.MOD_UNLOCK_RULE_FACTOR) + 1.3
            mod_sein_unlock_ema = (alpha * mod_sein_unlock_adj) + ((1.0 - alpha) * mod_sein_unlock_ema)
        return {
            "entity": "UnlockRule",
            "metric": "item_count",
            "ema": round(mod_sein_unlock_ema, 4),
            "slope": round(mod_sein_unlock_ema - mod_sein_unlock_prev, 4),
        }

    def filter_unlock_rule_above_sein(self, min_item_count: float = 9.5) -> List[ModulesSearchIndexerUnlockRuleRecord]:
        """Return UnlockRule records in search_indexer where item_count_sein >= threshold."""
        return [r for r in self._mod_sein_unlock_registry.values() if r.item_count_sein >= min_item_count]

    def export_unlock_rule_snapshot_sein(self) -> str:
        """Serialize UnlockRule search_indexer registry state as JSON snapshot."""
        mod_sein_unlock_rows = [
            {
                "id": r.unlock_rule_id,
                "stage": r.modules_sein_stage,
                "item_count": r.item_count_sein,
                "score": r.compute_unlock_rule_score_sein(),
            }
            for r in self._mod_sein_unlock_registry.values()
        ]
        return json.dumps({"domain": "modules", "module": "search_indexer", "entity": "UnlockRule", "rows": mod_sein_unlock_rows}, indent=2)

@dataclass
class ModulesSearchIndexerMasteryFloorRecord:
    """Full-Text Search Indexer record for MasteryFloor in Modules (MOD)."""
    mastery_floor_id: str
    modules_sein_stage: str = "IN_PROGRESS"
    avg_dwell_min_sein: float = 19.8
    mod_sein_master_tags: List[str] = field(default_factory=lambda: ["MOD", "sein", "mastery_floor"])
    mod_sein_master_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_mastery_floor_score_sein(self, weight: float = 1.38) -> float:
        """Evaluate sein weighted avg_dwell_min score for MasteryFloor."""
        mod_sein_master_raw = (self.avg_dwell_min_sein * weight) + 2.8
        mod_sein_master_clamped = max(17.0, min(152.0, mod_sein_master_raw))
        return round(mod_sein_master_clamped, 4)

    def validate_mastery_floor_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify MasteryFloor search_indexer invariants and avg_dwell_min bounds [17.0, 152.0]."""
        mod_sein_master_issues: List[str] = []
        if not self.mastery_floor_id:
            mod_sein_master_issues.append("MOD-sein-03: missing mastery_floor_id")
        if self.avg_dwell_min_sein < 17.0 or self.avg_dwell_min_sein > 152.0:
            mod_sein_master_issues.append(f"MOD-sein-03: avg_dwell_min={self.avg_dwell_min_sein} outside [17.0, 152.0]")
        if self.modules_sein_stage not in MOD_SEARCH_INDEXER_STATES:
            mod_sein_master_issues.append(f"MOD-sein-03: invalid stage {self.modules_sein_stage}")
        return len(mod_sein_master_issues) == 0, mod_sein_master_issues


class ModulesSearchIndexerMasteryFloorProcessor:
    """Full-Text Search Indexer processor for MasteryFloor within Modules (MOD)."""

    MOD_MASTERY_FLOOR_LIMIT = 152
    MOD_MASTERY_FLOOR_FACTOR = 1.38

    def __init__(self):
        self._mod_sein_master_registry: Dict[str, ModulesSearchIndexerMasteryFloorRecord] = {}
        self._mod_sein_master_audit: List[str] = []

    def upsert_mastery_floor_sein(self, rec_id: str, value: float, stage: str = "IN_PROGRESS") -> ModulesSearchIndexerMasteryFloorRecord:
        """Create or update MasteryFloor record with avg_dwell_min in search_indexer."""
        mod_sein_master_rec = ModulesSearchIndexerMasteryFloorRecord(
            mastery_floor_id=rec_id,
            modules_sein_stage=stage,
            avg_dwell_min_sein=float(value),
        )
        self._mod_sein_master_registry[rec_id] = mod_sein_master_rec
        self._mod_sein_master_audit.append(f"MOD:sein:MasteryFloor:{rec_id}={value:.2f}")
        return mod_sein_master_rec

    def quantiles_mastery_floor_band(self, mod_sein_master_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for MasteryFloor avg_dwell_min."""
        if not mod_sein_master_values:
            return {"entity": "MasteryFloor", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        mod_sein_master_sorted = sorted(round(v * self.MOD_MASTERY_FLOOR_FACTOR + 2.8, 4) for v in mod_sein_master_values)
        mod_sein_master_k = len(mod_sein_master_sorted) - 1
        mod_sein_master_p25 = mod_sein_master_sorted[int(0.25 * mod_sein_master_k)]
        mod_sein_master_p50 = mod_sein_master_sorted[int(0.50 * mod_sein_master_k)]
        mod_sein_master_p90 = mod_sein_master_sorted[int(0.90 * mod_sein_master_k)]
        return {
            "entity": "MasteryFloor",
            "metric": "avg_dwell_min",
            "p25": mod_sein_master_p25,
            "p50": mod_sein_master_p50,
            "p90": mod_sein_master_p90,
        }

    def filter_mastery_floor_above_sein(self, min_avg_dwell_min: float = 24.0) -> List[ModulesSearchIndexerMasteryFloorRecord]:
        """Return MasteryFloor records in search_indexer where avg_dwell_min_sein >= threshold."""
        return [r for r in self._mod_sein_master_registry.values() if r.avg_dwell_min_sein >= min_avg_dwell_min]

    def export_mastery_floor_snapshot_sein(self) -> str:
        """Serialize MasteryFloor search_indexer registry state as JSON snapshot."""
        mod_sein_master_rows = [
            {
                "id": r.mastery_floor_id,
                "stage": r.modules_sein_stage,
                "avg_dwell_min": r.avg_dwell_min_sein,
                "score": r.compute_mastery_floor_score_sein(),
            }
            for r in self._mod_sein_master_registry.values()
        ]
        return json.dumps({"domain": "modules", "module": "search_indexer", "entity": "MasteryFloor", "rows": mod_sein_master_rows}, indent=2)

@dataclass
class ModulesSearchIndexerSequenceOrderRecord:
    """Full-Text Search Indexer record for SequenceOrder in Modules (MOD)."""
    sequence_order_id: str
    modules_sein_stage: str = "COMPLETED"
    mastery_bar_sein: float = 7.3
    mod_sein_sequen_tags: List[str] = field(default_factory=lambda: ["MOD", "sein", "sequence_order"])
    mod_sein_sequen_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_sequence_order_score_sein(self, weight: float = 1.55) -> float:
        """Evaluate sein weighted mastery_bar score for SequenceOrder."""
        mod_sein_sequen_raw = (self.mastery_bar_sein * weight) + 4.3
        mod_sein_sequen_clamped = max(3.0, min(181.0, mod_sein_sequen_raw))
        return round(mod_sein_sequen_clamped, 4)

    def validate_sequence_order_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify SequenceOrder search_indexer invariants and mastery_bar bounds [3.0, 181.0]."""
        mod_sein_sequen_issues: List[str] = []
        if not self.sequence_order_id:
            mod_sein_sequen_issues.append("MOD-sein-04: missing sequence_order_id")
        if self.mastery_bar_sein < 3.0 or self.mastery_bar_sein > 181.0:
            mod_sein_sequen_issues.append(f"MOD-sein-04: mastery_bar={self.mastery_bar_sein} outside [3.0, 181.0]")
        if self.modules_sein_stage not in MOD_SEARCH_INDEXER_STATES:
            mod_sein_sequen_issues.append(f"MOD-sein-04: invalid stage {self.modules_sein_stage}")
        return len(mod_sein_sequen_issues) == 0, mod_sein_sequen_issues


class ModulesSearchIndexerSequenceOrderProcessor:
    """Full-Text Search Indexer processor for SequenceOrder within Modules (MOD)."""

    MOD_SEQUENCE_ORDER_LIMIT = 181
    MOD_SEQUENCE_ORDER_FACTOR = 1.55

    def __init__(self):
        self._mod_sein_sequen_registry: Dict[str, ModulesSearchIndexerSequenceOrderRecord] = {}
        self._mod_sein_sequen_audit: List[str] = []

    def upsert_sequence_order_sein(self, rec_id: str, value: float, stage: str = "COMPLETED") -> ModulesSearchIndexerSequenceOrderRecord:
        """Create or update SequenceOrder record with mastery_bar in search_indexer."""
        mod_sein_sequen_rec = ModulesSearchIndexerSequenceOrderRecord(
            sequence_order_id=rec_id,
            modules_sein_stage=stage,
            mastery_bar_sein=float(value),
        )
        self._mod_sein_sequen_registry[rec_id] = mod_sein_sequen_rec
        self._mod_sein_sequen_audit.append(f"MOD:sein:SequenceOrder:{rec_id}={value:.2f}")
        return mod_sein_sequen_rec

    def audit_sequence_order_drift(self, mod_sein_sequen_obs: List[float]) -> Dict[str, Any]:
        """Evaluate SequenceOrder threshold drift and integrity digest."""
        mod_sein_sequen_breaches = [x for x in mod_sein_sequen_obs if x < 3.0 or x > 181.0]
        mod_sein_sequen_digest_src = f"MOD:sein:SequenceOrder:{len(mod_sein_sequen_obs)}:{len(mod_sein_sequen_breaches)}"
        mod_sein_sequen_digest = hashlib.sha256(mod_sein_sequen_digest_src.encode("utf-8")).hexdigest()[:16]
        mod_sein_sequen_ratio = round(len(mod_sein_sequen_breaches) / float(len(mod_sein_sequen_obs)), 4) if mod_sein_sequen_obs else 0.0
        return {
            "entity": "SequenceOrder",
            "total": len(mod_sein_sequen_obs),
            "breaches": len(mod_sein_sequen_breaches),
            "breach_ratio": mod_sein_sequen_ratio,
            "digest": mod_sein_sequen_digest,
        }

    def filter_sequence_order_above_sein(self, min_mastery_bar: float = 13.5) -> List[ModulesSearchIndexerSequenceOrderRecord]:
        """Return SequenceOrder records in search_indexer where mastery_bar_sein >= threshold."""
        return [r for r in self._mod_sein_sequen_registry.values() if r.mastery_bar_sein >= min_mastery_bar]

    def export_sequence_order_snapshot_sein(self) -> str:
        """Serialize SequenceOrder search_indexer registry state as JSON snapshot."""
        mod_sein_sequen_rows = [
            {
                "id": r.sequence_order_id,
                "stage": r.modules_sein_stage,
                "mastery_bar": r.mastery_bar_sein,
                "score": r.compute_sequence_order_score_sein(),
            }
            for r in self._mod_sein_sequen_registry.values()
        ]
        return json.dumps({"domain": "modules", "module": "search_indexer", "entity": "SequenceOrder", "rows": mod_sein_sequen_rows}, indent=2)

@dataclass
class ModulesSearchIndexerContentGroupRecord:
    """Full-Text Search Indexer record for ContentGroup in Modules (MOD)."""
    content_group_id: str
    modules_sein_stage: str = "LOCKED"
    unlock_pct_sein: float = 15.1
    mod_sein_conten_tags: List[str] = field(default_factory=lambda: ["MOD", "sein", "content_group"])
    mod_sein_conten_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_content_group_score_sein(self, weight: float = 1.72) -> float:
        """Evaluate sein weighted unlock_pct score for ContentGroup."""
        mod_sein_conten_raw = (self.unlock_pct_sein * weight) + 1.1
        mod_sein_conten_clamped = max(14.0, min(60.0, mod_sein_conten_raw))
        return round(mod_sein_conten_clamped, 4)

    def validate_content_group_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ContentGroup search_indexer invariants and unlock_pct bounds [14.0, 60.0]."""
        mod_sein_conten_issues: List[str] = []
        if not self.content_group_id:
            mod_sein_conten_issues.append("MOD-sein-05: missing content_group_id")
        if self.unlock_pct_sein < 14.0 or self.unlock_pct_sein > 60.0:
            mod_sein_conten_issues.append(f"MOD-sein-05: unlock_pct={self.unlock_pct_sein} outside [14.0, 60.0]")
        if self.modules_sein_stage not in MOD_SEARCH_INDEXER_STATES:
            mod_sein_conten_issues.append(f"MOD-sein-05: invalid stage {self.modules_sein_stage}")
        return len(mod_sein_conten_issues) == 0, mod_sein_conten_issues


class ModulesSearchIndexerContentGroupProcessor:
    """Full-Text Search Indexer processor for ContentGroup within Modules (MOD)."""

    MOD_CONTENT_GROUP_LIMIT = 60
    MOD_CONTENT_GROUP_FACTOR = 1.72

    def __init__(self):
        self._mod_sein_conten_registry: Dict[str, ModulesSearchIndexerContentGroupRecord] = {}
        self._mod_sein_conten_audit: List[str] = []

    def upsert_content_group_sein(self, rec_id: str, value: float, stage: str = "LOCKED") -> ModulesSearchIndexerContentGroupRecord:
        """Create or update ContentGroup record with unlock_pct in search_indexer."""
        mod_sein_conten_rec = ModulesSearchIndexerContentGroupRecord(
            content_group_id=rec_id,
            modules_sein_stage=stage,
            unlock_pct_sein=float(value),
        )
        self._mod_sein_conten_registry[rec_id] = mod_sein_conten_rec
        self._mod_sein_conten_audit.append(f"MOD:sein:ContentGroup:{rec_id}={value:.2f}")
        return mod_sein_conten_rec

    def entropy_content_group_buckets(self, mod_sein_conten_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for ContentGroup."""
        if not mod_sein_conten_points:
            return {"entity": "ContentGroup", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        mod_sein_conten_lo, mod_sein_conten_hi = min(mod_sein_conten_points), max(mod_sein_conten_points)
        mod_sein_conten_span = (mod_sein_conten_hi - mod_sein_conten_lo) or 1.0
        mod_sein_conten_hist = [0] * bins
        for mod_sein_conten_p in mod_sein_conten_points:
            mod_sein_conten_bi = min(bins - 1, int(((mod_sein_conten_p - mod_sein_conten_lo) / mod_sein_conten_span) * bins))
            mod_sein_conten_hist[mod_sein_conten_bi] += 1
        mod_sein_conten_tot = float(len(mod_sein_conten_points))
        mod_sein_conten_ent = -sum((c / mod_sein_conten_tot) * math.log2(c / mod_sein_conten_tot) for c in mod_sein_conten_hist if c > 0)
        return {
            "entity": "ContentGroup",
            "bins": mod_sein_conten_hist,
            "entropy": round(mod_sein_conten_ent, 4),
        }

    def filter_content_group_above_sein(self, min_unlock_pct: float = 28.0) -> List[ModulesSearchIndexerContentGroupRecord]:
        """Return ContentGroup records in search_indexer where unlock_pct_sein >= threshold."""
        return [r for r in self._mod_sein_conten_registry.values() if r.unlock_pct_sein >= min_unlock_pct]

    def export_content_group_snapshot_sein(self) -> str:
        """Serialize ContentGroup search_indexer registry state as JSON snapshot."""
        mod_sein_conten_rows = [
            {
                "id": r.content_group_id,
                "stage": r.modules_sein_stage,
                "unlock_pct": r.unlock_pct_sein,
                "score": r.compute_content_group_score_sein(),
            }
            for r in self._mod_sein_conten_registry.values()
        ]
        return json.dumps({"domain": "modules", "module": "search_indexer", "entity": "ContentGroup", "rows": mod_sein_conten_rows}, indent=2)

@dataclass
class ModulesSearchIndexerRollupMetricRecord:
    """Full-Text Search Indexer record for RollupMetric in Modules (MOD)."""
    rollup_metric_id: str
    modules_sein_stage: str = "UNLOCKED"
    item_count_sein: float = 27.6
    mod_sein_rollup_tags: List[str] = field(default_factory=lambda: ["MOD", "sein", "rollup_metric"])
    mod_sein_rollup_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rollup_metric_score_sein(self, weight: float = 1.04) -> float:
        """Evaluate sein weighted item_count score for RollupMetric."""
        mod_sein_rollup_raw = (self.item_count_sein * weight) + 2.6
        mod_sein_rollup_clamped = max(25.0, min(89.0, mod_sein_rollup_raw))
        return round(mod_sein_rollup_clamped, 4)

    def validate_rollup_metric_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify RollupMetric search_indexer invariants and item_count bounds [25.0, 89.0]."""
        mod_sein_rollup_issues: List[str] = []
        if not self.rollup_metric_id:
            mod_sein_rollup_issues.append("MOD-sein-06: missing rollup_metric_id")
        if self.item_count_sein < 25.0 or self.item_count_sein > 89.0:
            mod_sein_rollup_issues.append(f"MOD-sein-06: item_count={self.item_count_sein} outside [25.0, 89.0]")
        if self.modules_sein_stage not in MOD_SEARCH_INDEXER_STATES:
            mod_sein_rollup_issues.append(f"MOD-sein-06: invalid stage {self.modules_sein_stage}")
        return len(mod_sein_rollup_issues) == 0, mod_sein_rollup_issues


class ModulesSearchIndexerRollupMetricProcessor:
    """Full-Text Search Indexer processor for RollupMetric within Modules (MOD)."""

    MOD_ROLLUP_METRIC_LIMIT = 89
    MOD_ROLLUP_METRIC_FACTOR = 1.04

    def __init__(self):
        self._mod_sein_rollup_registry: Dict[str, ModulesSearchIndexerRollupMetricRecord] = {}
        self._mod_sein_rollup_audit: List[str] = []

    def upsert_rollup_metric_sein(self, rec_id: str, value: float, stage: str = "UNLOCKED") -> ModulesSearchIndexerRollupMetricRecord:
        """Create or update RollupMetric record with item_count in search_indexer."""
        mod_sein_rollup_rec = ModulesSearchIndexerRollupMetricRecord(
            rollup_metric_id=rec_id,
            modules_sein_stage=stage,
            item_count_sein=float(value),
        )
        self._mod_sein_rollup_registry[rec_id] = mod_sein_rollup_rec
        self._mod_sein_rollup_audit.append(f"MOD:sein:RollupMetric:{rec_id}={value:.2f}")
        return mod_sein_rollup_rec

    def evaluate_rollup_metric_cohort(self, mod_sein_rollup_samples: List[float]) -> Dict[str, Any]:
        """Compute RollupMetric cohort dispersion and z-score outlier count."""
        if not mod_sein_rollup_samples:
            return {"entity": "RollupMetric", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        mod_sein_rollup_scaled = [round((v * self.MOD_ROLLUP_METRIC_FACTOR) + 2.6, 4) for v in mod_sein_rollup_samples]
        mod_sein_rollup_n = len(mod_sein_rollup_scaled)
        mod_sein_rollup_mean = sum(mod_sein_rollup_scaled) / float(mod_sein_rollup_n)
        mod_sein_rollup_var = sum((x - mod_sein_rollup_mean) ** 2 for x in mod_sein_rollup_scaled) / float(mod_sein_rollup_n)
        mod_sein_rollup_std = math.sqrt(mod_sein_rollup_var) or 1e-6
        mod_sein_rollup_outliers = sum(1 for x in mod_sein_rollup_scaled if abs(x - mod_sein_rollup_mean) > 2.0 * mod_sein_rollup_std)
        return {
            "entity": "RollupMetric",
            "metric": "item_count",
            "count": mod_sein_rollup_n,
            "mean": round(mod_sein_rollup_mean, 4),
            "std_dev": round(mod_sein_rollup_std, 4),
            "outliers": mod_sein_rollup_outliers,
        }

    def filter_rollup_metric_above_sein(self, min_item_count: float = 42.5) -> List[ModulesSearchIndexerRollupMetricRecord]:
        """Return RollupMetric records in search_indexer where item_count_sein >= threshold."""
        return [r for r in self._mod_sein_rollup_registry.values() if r.item_count_sein >= min_item_count]

    def export_rollup_metric_snapshot_sein(self) -> str:
        """Serialize RollupMetric search_indexer registry state as JSON snapshot."""
        mod_sein_rollup_rows = [
            {
                "id": r.rollup_metric_id,
                "stage": r.modules_sein_stage,
                "item_count": r.item_count_sein,
                "score": r.compute_rollup_metric_score_sein(),
            }
            for r in self._mod_sein_rollup_registry.values()
        ]
        return json.dumps({"domain": "modules", "module": "search_indexer", "entity": "RollupMetric", "rows": mod_sein_rollup_rows}, indent=2)
