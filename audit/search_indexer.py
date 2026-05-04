"""Enterprise LMS Audit: Full-Text Search Indexer.

Domain Code: AUD | Module: audit.search_indexer
Implements inverted token index, BM25-style scoring, and prefix lookup for ForensicEntry, HashChainLink, and AccessSnapshot.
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

AUD_SEARCH_INDEXER_VERSION = "2.6.2"
AUD_SEARCH_INDEXER_SEED = 232
AUD_SEARCH_INDEXER_STATES = ('RECORDED', 'HASHED', 'VERIFIED', 'SEALED')
AUD_SEARCH_INDEXER_METRICS = ('chain_depth', 'verify_latency', 'anomaly_weight', 'event_volume')


@dataclass
class AuditSearchIndexerDescriptor:
    """Typed descriptor for Audit ForensicEntry (AUD)."""
    audit_uid: str = field(default_factory=lambda: f"AUD-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ForensicEntry"
    lifecycle_state: str = "RECORDED"
    chain_depth: float = 0.57
    verify_latency: float = 2.1
    anomaly_weight: float = 62.0
    event_volume: float = 1.6
    labels: List[str] = field(default_factory=lambda: ["audit", "aud", "search_indexer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_aud(self) -> str:
        """Generate deterministic SHA-256 signature for ForensicEntry."""
        raw_str = f"{self.audit_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.chain_depth:.4f}|aud_search_indexer_232"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_aud_map(self) -> Dict[str, Any]:
        """Convert ForensicEntry descriptor to canonical dictionary."""
        return {
            "audit_uid": self.audit_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "chain_depth": self.chain_depth,
            "verify_latency": self.verify_latency,
            "anomaly_weight": self.anomaly_weight,
            "event_volume": self.event_volume,
            "signature": self.signature_aud(),
        }

class AuditSearchIndexerIndex:
    """Inverted token index with BM25-inspired ranking for Audit (AUD)."""

    def __init__(self):
        self._audit_docs: Dict[str, str] = {}
        self._doc_len: Dict[str, int] = {}
        self._postings: Dict[str, Dict[str, int]] = defaultdict(dict)

    def _tokenize_aud(self, text: str) -> List[str]:
        return re.findall(r"[a-z0-9_]{2,}", text.lower())

    def index_forensic_entry(self, doc_id: str, text: str) -> int:
        """Index ForensicEntry document text into inverted postings."""
        tokens = self._tokenize_aud(text)
        self._audit_docs[doc_id] = text
        self._doc_len[doc_id] = len(tokens)
        for tok in tokens:
            self._postings[tok][doc_id] = self._postings[tok].get(doc_id, 0) + 1
        return len(tokens)

    def search_hash_chain_link(self, query: str, limit: int = 17) -> List[Tuple[str, float]]:
        """Rank matching HashChainLink documents by BM25-weighted relevance."""
        q_tokens = self._tokenize_aud(query)
        n_docs = len(self._audit_docs)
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
class AuditSearchIndexerForensicEntryRecord:
    """Full-Text Search Indexer record for ForensicEntry in Audit (AUD)."""
    forensic_entry_id: str
    audit_sein_stage: str = "RECORDED"
    chain_depth_sein: float = 11.8
    aud_sein_forens_tags: List[str] = field(default_factory=lambda: ["AUD", "sein", "forensic_entry"])
    aud_sein_forens_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_forensic_entry_score_sein(self, weight: float = 1.62) -> float:
        """Evaluate sein weighted chain_depth score for ForensicEntry."""
        aud_sein_forens_raw = (self.chain_depth_sein * weight) + 3.8
        aud_sein_forens_clamped = max(8.0, min(132.0, aud_sein_forens_raw))
        return round(aud_sein_forens_clamped, 4)

    def validate_forensic_entry_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ForensicEntry search_indexer invariants and chain_depth bounds [8.0, 132.0]."""
        aud_sein_forens_issues: List[str] = []
        if not self.forensic_entry_id:
            aud_sein_forens_issues.append("AUD-sein-01: missing forensic_entry_id")
        if self.chain_depth_sein < 8.0 or self.chain_depth_sein > 132.0:
            aud_sein_forens_issues.append(f"AUD-sein-01: chain_depth={self.chain_depth_sein} outside [8.0, 132.0]")
        if self.audit_sein_stage not in AUD_SEARCH_INDEXER_STATES:
            aud_sein_forens_issues.append(f"AUD-sein-01: invalid stage {self.audit_sein_stage}")
        return len(aud_sein_forens_issues) == 0, aud_sein_forens_issues


class AuditSearchIndexerForensicEntryProcessor:
    """Full-Text Search Indexer processor for ForensicEntry within Audit (AUD)."""

    AUD_FORENSIC_ENTRY_LIMIT = 132
    AUD_FORENSIC_ENTRY_FACTOR = 1.62

    def __init__(self):
        self._aud_sein_forens_registry: Dict[str, AuditSearchIndexerForensicEntryRecord] = {}
        self._aud_sein_forens_audit: List[str] = []

    def upsert_forensic_entry_sein(self, rec_id: str, value: float, stage: str = "RECORDED") -> AuditSearchIndexerForensicEntryRecord:
        """Create or update ForensicEntry record with chain_depth in search_indexer."""
        aud_sein_forens_rec = AuditSearchIndexerForensicEntryRecord(
            forensic_entry_id=rec_id,
            audit_sein_stage=stage,
            chain_depth_sein=float(value),
        )
        self._aud_sein_forens_registry[rec_id] = aud_sein_forens_rec
        self._aud_sein_forens_audit.append(f"AUD:sein:ForensicEntry:{rec_id}={value:.2f}")
        return aud_sein_forens_rec

    def evaluate_forensic_entry_cohort(self, aud_sein_forens_samples: List[float]) -> Dict[str, Any]:
        """Compute ForensicEntry cohort dispersion and z-score outlier count."""
        if not aud_sein_forens_samples:
            return {"entity": "ForensicEntry", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        aud_sein_forens_scaled = [round((v * self.AUD_FORENSIC_ENTRY_FACTOR) + 3.8, 4) for v in aud_sein_forens_samples]
        aud_sein_forens_n = len(aud_sein_forens_scaled)
        aud_sein_forens_mean = sum(aud_sein_forens_scaled) / float(aud_sein_forens_n)
        aud_sein_forens_var = sum((x - aud_sein_forens_mean) ** 2 for x in aud_sein_forens_scaled) / float(aud_sein_forens_n)
        aud_sein_forens_std = math.sqrt(aud_sein_forens_var) or 1e-6
        aud_sein_forens_outliers = sum(1 for x in aud_sein_forens_scaled if abs(x - aud_sein_forens_mean) > 2.0 * aud_sein_forens_std)
        return {
            "entity": "ForensicEntry",
            "metric": "chain_depth",
            "count": aud_sein_forens_n,
            "mean": round(aud_sein_forens_mean, 4),
            "std_dev": round(aud_sein_forens_std, 4),
            "outliers": aud_sein_forens_outliers,
        }

    def filter_forensic_entry_above_sein(self, min_chain_depth: float = 8.0) -> List[AuditSearchIndexerForensicEntryRecord]:
        """Return ForensicEntry records in search_indexer where chain_depth_sein >= threshold."""
        return [r for r in self._aud_sein_forens_registry.values() if r.chain_depth_sein >= min_chain_depth]

    def export_forensic_entry_snapshot_sein(self) -> str:
        """Serialize ForensicEntry search_indexer registry state as JSON snapshot."""
        aud_sein_forens_rows = [
            {
                "id": r.forensic_entry_id,
                "stage": r.audit_sein_stage,
                "chain_depth": r.chain_depth_sein,
                "score": r.compute_forensic_entry_score_sein(),
            }
            for r in self._aud_sein_forens_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "search_indexer", "entity": "ForensicEntry", "rows": aud_sein_forens_rows}, indent=2)

@dataclass
class AuditSearchIndexerHashChainLinkRecord:
    """Full-Text Search Indexer record for HashChainLink in Audit (AUD)."""
    hash_chain_link_id: str
    audit_sein_stage: str = "HASHED"
    verify_latency_sein: float = 22.5
    aud_sein_hash_c_tags: List[str] = field(default_factory=lambda: ["AUD", "sein", "hash_chain_link"])
    aud_sein_hash_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_hash_chain_link_score_sein(self, weight: float = 1.79) -> float:
        """Evaluate sein weighted verify_latency score for HashChainLink."""
        aud_sein_hash_c_raw = (self.verify_latency_sein * weight) + 3.5
        aud_sein_hash_c_clamped = max(19.0, min(161.0, aud_sein_hash_c_raw))
        return round(aud_sein_hash_c_clamped, 4)

    def validate_hash_chain_link_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify HashChainLink search_indexer invariants and verify_latency bounds [19.0, 161.0]."""
        aud_sein_hash_c_issues: List[str] = []
        if not self.hash_chain_link_id:
            aud_sein_hash_c_issues.append("AUD-sein-02: missing hash_chain_link_id")
        if self.verify_latency_sein < 19.0 or self.verify_latency_sein > 161.0:
            aud_sein_hash_c_issues.append(f"AUD-sein-02: verify_latency={self.verify_latency_sein} outside [19.0, 161.0]")
        if self.audit_sein_stage not in AUD_SEARCH_INDEXER_STATES:
            aud_sein_hash_c_issues.append(f"AUD-sein-02: invalid stage {self.audit_sein_stage}")
        return len(aud_sein_hash_c_issues) == 0, aud_sein_hash_c_issues


class AuditSearchIndexerHashChainLinkProcessor:
    """Full-Text Search Indexer processor for HashChainLink within Audit (AUD)."""

    AUD_HASH_CHAIN_LINK_LIMIT = 161
    AUD_HASH_CHAIN_LINK_FACTOR = 1.79

    def __init__(self):
        self._aud_sein_hash_c_registry: Dict[str, AuditSearchIndexerHashChainLinkRecord] = {}
        self._aud_sein_hash_c_audit: List[str] = []

    def upsert_hash_chain_link_sein(self, rec_id: str, value: float, stage: str = "HASHED") -> AuditSearchIndexerHashChainLinkRecord:
        """Create or update HashChainLink record with verify_latency in search_indexer."""
        aud_sein_hash_c_rec = AuditSearchIndexerHashChainLinkRecord(
            hash_chain_link_id=rec_id,
            audit_sein_stage=stage,
            verify_latency_sein=float(value),
        )
        self._aud_sein_hash_c_registry[rec_id] = aud_sein_hash_c_rec
        self._aud_sein_hash_c_audit.append(f"AUD:sein:HashChainLink:{rec_id}={value:.2f}")
        return aud_sein_hash_c_rec

    def smooth_hash_chain_link_series(self, aud_sein_hash_c_series: List[float], alpha: float = 0.68) -> Dict[str, Any]:
        """Apply exponential smoothing over HashChainLink verify_latency time series."""
        if not aud_sein_hash_c_series:
            return {"entity": "HashChainLink", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        aud_sein_hash_c_ema = aud_sein_hash_c_series[0] * self.AUD_HASH_CHAIN_LINK_FACTOR
        aud_sein_hash_c_prev = aud_sein_hash_c_ema
        for aud_sein_hash_c_pt in aud_sein_hash_c_series[1:]:
            aud_sein_hash_c_prev = aud_sein_hash_c_ema
            aud_sein_hash_c_adj = (aud_sein_hash_c_pt * self.AUD_HASH_CHAIN_LINK_FACTOR) + 3.5
            aud_sein_hash_c_ema = (alpha * aud_sein_hash_c_adj) + ((1.0 - alpha) * aud_sein_hash_c_ema)
        return {
            "entity": "HashChainLink",
            "metric": "verify_latency",
            "ema": round(aud_sein_hash_c_ema, 4),
            "slope": round(aud_sein_hash_c_ema - aud_sein_hash_c_prev, 4),
        }

    def filter_hash_chain_link_above_sein(self, min_verify_latency: float = 22.5) -> List[AuditSearchIndexerHashChainLinkRecord]:
        """Return HashChainLink records in search_indexer where verify_latency_sein >= threshold."""
        return [r for r in self._aud_sein_hash_c_registry.values() if r.verify_latency_sein >= min_verify_latency]

    def export_hash_chain_link_snapshot_sein(self) -> str:
        """Serialize HashChainLink search_indexer registry state as JSON snapshot."""
        aud_sein_hash_c_rows = [
            {
                "id": r.hash_chain_link_id,
                "stage": r.audit_sein_stage,
                "verify_latency": r.verify_latency_sein,
                "score": r.compute_hash_chain_link_score_sein(),
            }
            for r in self._aud_sein_hash_c_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "search_indexer", "entity": "HashChainLink", "rows": aud_sein_hash_c_rows}, indent=2)

@dataclass
class AuditSearchIndexerAccessSnapshotRecord:
    """Full-Text Search Indexer record for AccessSnapshot in Audit (AUD)."""
    access_snapshot_id: str
    audit_sein_stage: str = "VERIFIED"
    anomaly_weight_sein: float = 8.2
    aud_sein_access_tags: List[str] = field(default_factory=lambda: ["AUD", "sein", "access_snapshot"])
    aud_sein_access_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_access_snapshot_score_sein(self, weight: float = 1.11) -> float:
        """Evaluate sein weighted anomaly_weight score for AccessSnapshot."""
        aud_sein_access_raw = (self.anomaly_weight_sein * weight) + 3.2
        aud_sein_access_clamped = max(5.0, min(190.0, aud_sein_access_raw))
        return round(aud_sein_access_clamped, 4)

    def validate_access_snapshot_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify AccessSnapshot search_indexer invariants and anomaly_weight bounds [5.0, 190.0]."""
        aud_sein_access_issues: List[str] = []
        if not self.access_snapshot_id:
            aud_sein_access_issues.append("AUD-sein-03: missing access_snapshot_id")
        if self.anomaly_weight_sein < 5.0 or self.anomaly_weight_sein > 190.0:
            aud_sein_access_issues.append(f"AUD-sein-03: anomaly_weight={self.anomaly_weight_sein} outside [5.0, 190.0]")
        if self.audit_sein_stage not in AUD_SEARCH_INDEXER_STATES:
            aud_sein_access_issues.append(f"AUD-sein-03: invalid stage {self.audit_sein_stage}")
        return len(aud_sein_access_issues) == 0, aud_sein_access_issues


class AuditSearchIndexerAccessSnapshotProcessor:
    """Full-Text Search Indexer processor for AccessSnapshot within Audit (AUD)."""

    AUD_ACCESS_SNAPSHOT_LIMIT = 190
    AUD_ACCESS_SNAPSHOT_FACTOR = 1.11

    def __init__(self):
        self._aud_sein_access_registry: Dict[str, AuditSearchIndexerAccessSnapshotRecord] = {}
        self._aud_sein_access_audit: List[str] = []

    def upsert_access_snapshot_sein(self, rec_id: str, value: float, stage: str = "VERIFIED") -> AuditSearchIndexerAccessSnapshotRecord:
        """Create or update AccessSnapshot record with anomaly_weight in search_indexer."""
        aud_sein_access_rec = AuditSearchIndexerAccessSnapshotRecord(
            access_snapshot_id=rec_id,
            audit_sein_stage=stage,
            anomaly_weight_sein=float(value),
        )
        self._aud_sein_access_registry[rec_id] = aud_sein_access_rec
        self._aud_sein_access_audit.append(f"AUD:sein:AccessSnapshot:{rec_id}={value:.2f}")
        return aud_sein_access_rec

    def quantiles_access_snapshot_band(self, aud_sein_access_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for AccessSnapshot anomaly_weight."""
        if not aud_sein_access_values:
            return {"entity": "AccessSnapshot", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        aud_sein_access_sorted = sorted(round(v * self.AUD_ACCESS_SNAPSHOT_FACTOR + 3.2, 4) for v in aud_sein_access_values)
        aud_sein_access_k = len(aud_sein_access_sorted) - 1
        aud_sein_access_p25 = aud_sein_access_sorted[int(0.25 * aud_sein_access_k)]
        aud_sein_access_p50 = aud_sein_access_sorted[int(0.50 * aud_sein_access_k)]
        aud_sein_access_p90 = aud_sein_access_sorted[int(0.90 * aud_sein_access_k)]
        return {
            "entity": "AccessSnapshot",
            "metric": "anomaly_weight",
            "p25": aud_sein_access_p25,
            "p50": aud_sein_access_p50,
            "p90": aud_sein_access_p90,
        }

    def filter_access_snapshot_above_sein(self, min_anomaly_weight: float = 12.0) -> List[AuditSearchIndexerAccessSnapshotRecord]:
        """Return AccessSnapshot records in search_indexer where anomaly_weight_sein >= threshold."""
        return [r for r in self._aud_sein_access_registry.values() if r.anomaly_weight_sein >= min_anomaly_weight]

    def export_access_snapshot_snapshot_sein(self) -> str:
        """Serialize AccessSnapshot search_indexer registry state as JSON snapshot."""
        aud_sein_access_rows = [
            {
                "id": r.access_snapshot_id,
                "stage": r.audit_sein_stage,
                "anomaly_weight": r.anomaly_weight_sein,
                "score": r.compute_access_snapshot_score_sein(),
            }
            for r in self._aud_sein_access_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "search_indexer", "entity": "AccessSnapshot", "rows": aud_sein_access_rows}, indent=2)

@dataclass
class AuditSearchIndexerRetentionRuleRecord:
    """Full-Text Search Indexer record for RetentionRule in Audit (AUD)."""
    retention_rule_id: str
    audit_sein_stage: str = "SEALED"
    event_volume_sein: float = 18.9
    aud_sein_retent_tags: List[str] = field(default_factory=lambda: ["AUD", "sein", "retention_rule"])
    aud_sein_retent_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_retention_rule_score_sein(self, weight: float = 1.28) -> float:
        """Evaluate sein weighted event_volume score for RetentionRule."""
        aud_sein_retent_raw = (self.event_volume_sein * weight) + 2.9
        aud_sein_retent_clamped = max(16.0, min(69.0, aud_sein_retent_raw))
        return round(aud_sein_retent_clamped, 4)

    def validate_retention_rule_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify RetentionRule search_indexer invariants and event_volume bounds [16.0, 69.0]."""
        aud_sein_retent_issues: List[str] = []
        if not self.retention_rule_id:
            aud_sein_retent_issues.append("AUD-sein-04: missing retention_rule_id")
        if self.event_volume_sein < 16.0 or self.event_volume_sein > 69.0:
            aud_sein_retent_issues.append(f"AUD-sein-04: event_volume={self.event_volume_sein} outside [16.0, 69.0]")
        if self.audit_sein_stage not in AUD_SEARCH_INDEXER_STATES:
            aud_sein_retent_issues.append(f"AUD-sein-04: invalid stage {self.audit_sein_stage}")
        return len(aud_sein_retent_issues) == 0, aud_sein_retent_issues


class AuditSearchIndexerRetentionRuleProcessor:
    """Full-Text Search Indexer processor for RetentionRule within Audit (AUD)."""

    AUD_RETENTION_RULE_LIMIT = 69
    AUD_RETENTION_RULE_FACTOR = 1.28

    def __init__(self):
        self._aud_sein_retent_registry: Dict[str, AuditSearchIndexerRetentionRuleRecord] = {}
        self._aud_sein_retent_audit: List[str] = []

    def upsert_retention_rule_sein(self, rec_id: str, value: float, stage: str = "SEALED") -> AuditSearchIndexerRetentionRuleRecord:
        """Create or update RetentionRule record with event_volume in search_indexer."""
        aud_sein_retent_rec = AuditSearchIndexerRetentionRuleRecord(
            retention_rule_id=rec_id,
            audit_sein_stage=stage,
            event_volume_sein=float(value),
        )
        self._aud_sein_retent_registry[rec_id] = aud_sein_retent_rec
        self._aud_sein_retent_audit.append(f"AUD:sein:RetentionRule:{rec_id}={value:.2f}")
        return aud_sein_retent_rec

    def audit_retention_rule_drift(self, aud_sein_retent_obs: List[float]) -> Dict[str, Any]:
        """Evaluate RetentionRule threshold drift and integrity digest."""
        aud_sein_retent_breaches = [x for x in aud_sein_retent_obs if x < 16.0 or x > 69.0]
        aud_sein_retent_digest_src = f"AUD:sein:RetentionRule:{len(aud_sein_retent_obs)}:{len(aud_sein_retent_breaches)}"
        aud_sein_retent_digest = hashlib.sha256(aud_sein_retent_digest_src.encode("utf-8")).hexdigest()[:16]
        aud_sein_retent_ratio = round(len(aud_sein_retent_breaches) / float(len(aud_sein_retent_obs)), 4) if aud_sein_retent_obs else 0.0
        return {
            "entity": "RetentionRule",
            "total": len(aud_sein_retent_obs),
            "breaches": len(aud_sein_retent_breaches),
            "breach_ratio": aud_sein_retent_ratio,
            "digest": aud_sein_retent_digest,
        }

    def filter_retention_rule_above_sein(self, min_event_volume: float = 26.5) -> List[AuditSearchIndexerRetentionRuleRecord]:
        """Return RetentionRule records in search_indexer where event_volume_sein >= threshold."""
        return [r for r in self._aud_sein_retent_registry.values() if r.event_volume_sein >= min_event_volume]

    def export_retention_rule_snapshot_sein(self) -> str:
        """Serialize RetentionRule search_indexer registry state as JSON snapshot."""
        aud_sein_retent_rows = [
            {
                "id": r.retention_rule_id,
                "stage": r.audit_sein_stage,
                "event_volume": r.event_volume_sein,
                "score": r.compute_retention_rule_score_sein(),
            }
            for r in self._aud_sein_retent_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "search_indexer", "entity": "RetentionRule", "rows": aud_sein_retent_rows}, indent=2)

@dataclass
class AuditSearchIndexerTamperProbeRecord:
    """Full-Text Search Indexer record for TamperProbe in Audit (AUD)."""
    tamper_probe_id: str
    audit_sein_stage: str = "RECORDED"
    chain_depth_sein: float = 4.6
    aud_sein_tamper_tags: List[str] = field(default_factory=lambda: ["AUD", "sein", "tamper_probe"])
    aud_sein_tamper_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tamper_probe_score_sein(self, weight: float = 1.45) -> float:
        """Evaluate sein weighted chain_depth score for TamperProbe."""
        aud_sein_tamper_raw = (self.chain_depth_sein * weight) + 2.6
        aud_sein_tamper_clamped = max(2.0, min(98.0, aud_sein_tamper_raw))
        return round(aud_sein_tamper_clamped, 4)

    def validate_tamper_probe_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify TamperProbe search_indexer invariants and chain_depth bounds [2.0, 98.0]."""
        aud_sein_tamper_issues: List[str] = []
        if not self.tamper_probe_id:
            aud_sein_tamper_issues.append("AUD-sein-05: missing tamper_probe_id")
        if self.chain_depth_sein < 2.0 or self.chain_depth_sein > 98.0:
            aud_sein_tamper_issues.append(f"AUD-sein-05: chain_depth={self.chain_depth_sein} outside [2.0, 98.0]")
        if self.audit_sein_stage not in AUD_SEARCH_INDEXER_STATES:
            aud_sein_tamper_issues.append(f"AUD-sein-05: invalid stage {self.audit_sein_stage}")
        return len(aud_sein_tamper_issues) == 0, aud_sein_tamper_issues


class AuditSearchIndexerTamperProbeProcessor:
    """Full-Text Search Indexer processor for TamperProbe within Audit (AUD)."""

    AUD_TAMPER_PROBE_LIMIT = 98
    AUD_TAMPER_PROBE_FACTOR = 1.45

    def __init__(self):
        self._aud_sein_tamper_registry: Dict[str, AuditSearchIndexerTamperProbeRecord] = {}
        self._aud_sein_tamper_audit: List[str] = []

    def upsert_tamper_probe_sein(self, rec_id: str, value: float, stage: str = "RECORDED") -> AuditSearchIndexerTamperProbeRecord:
        """Create or update TamperProbe record with chain_depth in search_indexer."""
        aud_sein_tamper_rec = AuditSearchIndexerTamperProbeRecord(
            tamper_probe_id=rec_id,
            audit_sein_stage=stage,
            chain_depth_sein=float(value),
        )
        self._aud_sein_tamper_registry[rec_id] = aud_sein_tamper_rec
        self._aud_sein_tamper_audit.append(f"AUD:sein:TamperProbe:{rec_id}={value:.2f}")
        return aud_sein_tamper_rec

    def entropy_tamper_probe_buckets(self, aud_sein_tamper_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for TamperProbe."""
        if not aud_sein_tamper_points:
            return {"entity": "TamperProbe", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        aud_sein_tamper_lo, aud_sein_tamper_hi = min(aud_sein_tamper_points), max(aud_sein_tamper_points)
        aud_sein_tamper_span = (aud_sein_tamper_hi - aud_sein_tamper_lo) or 1.0
        aud_sein_tamper_hist = [0] * bins
        for aud_sein_tamper_p in aud_sein_tamper_points:
            aud_sein_tamper_bi = min(bins - 1, int(((aud_sein_tamper_p - aud_sein_tamper_lo) / aud_sein_tamper_span) * bins))
            aud_sein_tamper_hist[aud_sein_tamper_bi] += 1
        aud_sein_tamper_tot = float(len(aud_sein_tamper_points))
        aud_sein_tamper_ent = -sum((c / aud_sein_tamper_tot) * math.log2(c / aud_sein_tamper_tot) for c in aud_sein_tamper_hist if c > 0)
        return {
            "entity": "TamperProbe",
            "bins": aud_sein_tamper_hist,
            "entropy": round(aud_sein_tamper_ent, 4),
        }

    def filter_tamper_probe_above_sein(self, min_chain_depth: float = 16.0) -> List[AuditSearchIndexerTamperProbeRecord]:
        """Return TamperProbe records in search_indexer where chain_depth_sein >= threshold."""
        return [r for r in self._aud_sein_tamper_registry.values() if r.chain_depth_sein >= min_chain_depth]

    def export_tamper_probe_snapshot_sein(self) -> str:
        """Serialize TamperProbe search_indexer registry state as JSON snapshot."""
        aud_sein_tamper_rows = [
            {
                "id": r.tamper_probe_id,
                "stage": r.audit_sein_stage,
                "chain_depth": r.chain_depth_sein,
                "score": r.compute_tamper_probe_score_sein(),
            }
            for r in self._aud_sein_tamper_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "search_indexer", "entity": "TamperProbe", "rows": aud_sein_tamper_rows}, indent=2)

@dataclass
class AuditSearchIndexerComplianceDigestRecord:
    """Full-Text Search Indexer record for ComplianceDigest in Audit (AUD)."""
    compliance_digest_id: str
    audit_sein_stage: str = "HASHED"
    verify_latency_sein: float = 15.3
    aud_sein_compli_tags: List[str] = field(default_factory=lambda: ["AUD", "sein", "compliance_digest"])
    aud_sein_compli_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_compliance_digest_score_sein(self, weight: float = 1.62) -> float:
        """Evaluate sein weighted verify_latency score for ComplianceDigest."""
        aud_sein_compli_raw = (self.verify_latency_sein * weight) + 2.3
        aud_sein_compli_clamped = max(13.0, min(127.0, aud_sein_compli_raw))
        return round(aud_sein_compli_clamped, 4)

    def validate_compliance_digest_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ComplianceDigest search_indexer invariants and verify_latency bounds [13.0, 127.0]."""
        aud_sein_compli_issues: List[str] = []
        if not self.compliance_digest_id:
            aud_sein_compli_issues.append("AUD-sein-06: missing compliance_digest_id")
        if self.verify_latency_sein < 13.0 or self.verify_latency_sein > 127.0:
            aud_sein_compli_issues.append(f"AUD-sein-06: verify_latency={self.verify_latency_sein} outside [13.0, 127.0]")
        if self.audit_sein_stage not in AUD_SEARCH_INDEXER_STATES:
            aud_sein_compli_issues.append(f"AUD-sein-06: invalid stage {self.audit_sein_stage}")
        return len(aud_sein_compli_issues) == 0, aud_sein_compli_issues


class AuditSearchIndexerComplianceDigestProcessor:
    """Full-Text Search Indexer processor for ComplianceDigest within Audit (AUD)."""

    AUD_COMPLIANCE_DIGEST_LIMIT = 127
    AUD_COMPLIANCE_DIGEST_FACTOR = 1.62

    def __init__(self):
        self._aud_sein_compli_registry: Dict[str, AuditSearchIndexerComplianceDigestRecord] = {}
        self._aud_sein_compli_audit: List[str] = []

    def upsert_compliance_digest_sein(self, rec_id: str, value: float, stage: str = "HASHED") -> AuditSearchIndexerComplianceDigestRecord:
        """Create or update ComplianceDigest record with verify_latency in search_indexer."""
        aud_sein_compli_rec = AuditSearchIndexerComplianceDigestRecord(
            compliance_digest_id=rec_id,
            audit_sein_stage=stage,
            verify_latency_sein=float(value),
        )
        self._aud_sein_compli_registry[rec_id] = aud_sein_compli_rec
        self._aud_sein_compli_audit.append(f"AUD:sein:ComplianceDigest:{rec_id}={value:.2f}")
        return aud_sein_compli_rec

    def evaluate_compliance_digest_cohort(self, aud_sein_compli_samples: List[float]) -> Dict[str, Any]:
        """Compute ComplianceDigest cohort dispersion and z-score outlier count."""
        if not aud_sein_compli_samples:
            return {"entity": "ComplianceDigest", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        aud_sein_compli_scaled = [round((v * self.AUD_COMPLIANCE_DIGEST_FACTOR) + 2.3, 4) for v in aud_sein_compli_samples]
        aud_sein_compli_n = len(aud_sein_compli_scaled)
        aud_sein_compli_mean = sum(aud_sein_compli_scaled) / float(aud_sein_compli_n)
        aud_sein_compli_var = sum((x - aud_sein_compli_mean) ** 2 for x in aud_sein_compli_scaled) / float(aud_sein_compli_n)
        aud_sein_compli_std = math.sqrt(aud_sein_compli_var) or 1e-6
        aud_sein_compli_outliers = sum(1 for x in aud_sein_compli_scaled if abs(x - aud_sein_compli_mean) > 2.0 * aud_sein_compli_std)
        return {
            "entity": "ComplianceDigest",
            "metric": "verify_latency",
            "count": aud_sein_compli_n,
            "mean": round(aud_sein_compli_mean, 4),
            "std_dev": round(aud_sein_compli_std, 4),
            "outliers": aud_sein_compli_outliers,
        }

    def filter_compliance_digest_above_sein(self, min_verify_latency: float = 30.5) -> List[AuditSearchIndexerComplianceDigestRecord]:
        """Return ComplianceDigest records in search_indexer where verify_latency_sein >= threshold."""
        return [r for r in self._aud_sein_compli_registry.values() if r.verify_latency_sein >= min_verify_latency]

    def export_compliance_digest_snapshot_sein(self) -> str:
        """Serialize ComplianceDigest search_indexer registry state as JSON snapshot."""
        aud_sein_compli_rows = [
            {
                "id": r.compliance_digest_id,
                "stage": r.audit_sein_stage,
                "verify_latency": r.verify_latency_sein,
                "score": r.compute_compliance_digest_score_sein(),
            }
            for r in self._aud_sein_compli_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "search_indexer", "entity": "ComplianceDigest", "rows": aud_sein_compli_rows}, indent=2)
