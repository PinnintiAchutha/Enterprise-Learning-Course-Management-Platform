"""Enterprise LMS Proctoring: Full-Text Search Indexer.

Domain Code: PRC | Module: proctoring.search_indexer
Implements inverted token index, BM25-style scoring, and prefix lookup for FocusTelemetry, FullscreenLock, and SnapshotPulse.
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

PRC_SEARCH_INDEXER_VERSION = "2.6.8"
PRC_SEARCH_INDEXER_SEED = 368
PRC_SEARCH_INDEXER_STATES = ('ARMED', 'MONITORING', 'WARNED', 'CONCLUDED')
PRC_SEARCH_INDEXER_METRICS = ('blur_count', 'integrity_pct', 'idle_seconds', 'risk_score')


@dataclass
class ProctoringSearchIndexerDescriptor:
    """Typed descriptor for Proctoring FocusTelemetry (PRC)."""
    proctoring_uid: str = field(default_factory=lambda: f"PRC-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "FocusTelemetry"
    lifecycle_state: str = "ARMED"
    blur_count: float = 0.43
    integrity_pct: float = 1.4
    idle_seconds: float = 18.0
    risk_score: float = 1.6
    labels: List[str] = field(default_factory=lambda: ["proctoring", "prc", "search_indexer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_prc(self) -> str:
        """Generate deterministic SHA-256 signature for FocusTelemetry."""
        raw_str = f"{self.proctoring_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.blur_count:.4f}|prc_search_indexer_368"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_prc_map(self) -> Dict[str, Any]:
        """Convert FocusTelemetry descriptor to canonical dictionary."""
        return {
            "proctoring_uid": self.proctoring_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "blur_count": self.blur_count,
            "integrity_pct": self.integrity_pct,
            "idle_seconds": self.idle_seconds,
            "risk_score": self.risk_score,
            "signature": self.signature_prc(),
        }

class ProctoringSearchIndexerIndex:
    """Inverted token index with BM25-inspired ranking for Proctoring (PRC)."""

    def __init__(self):
        self._proctoring_docs: Dict[str, str] = {}
        self._doc_len: Dict[str, int] = {}
        self._postings: Dict[str, Dict[str, int]] = defaultdict(dict)

    def _tokenize_prc(self, text: str) -> List[str]:
        return re.findall(r"[a-z0-9_]{2,}", text.lower())

    def index_focus_telemetry(self, doc_id: str, text: str) -> int:
        """Index FocusTelemetry document text into inverted postings."""
        tokens = self._tokenize_prc(text)
        self._proctoring_docs[doc_id] = text
        self._doc_len[doc_id] = len(tokens)
        for tok in tokens:
            self._postings[tok][doc_id] = self._postings[tok].get(doc_id, 0) + 1
        return len(tokens)

    def search_fullscreen_lock(self, query: str, limit: int = 18) -> List[Tuple[str, float]]:
        """Rank matching FullscreenLock documents by BM25-weighted relevance."""
        q_tokens = self._tokenize_prc(query)
        n_docs = len(self._proctoring_docs)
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
class ProctoringSearchIndexerFocusTelemetryRecord:
    """Full-Text Search Indexer record for FocusTelemetry in Proctoring (PRC)."""
    focus_telemetry_id: str
    proctoring_sein_stage: str = "ARMED"
    blur_count_sein: float = 21.3
    prc_sein_focus__tags: List[str] = field(default_factory=lambda: ["PRC", "sein", "focus_telemetry"])
    prc_sein_focus__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_focus_telemetry_score_sein(self, weight: float = 1.28) -> float:
        """Evaluate sein weighted blur_count score for FocusTelemetry."""
        prc_sein_focus__raw = (self.blur_count_sein * weight) + 2.3
        prc_sein_focus__clamped = max(19.0, min(118.0, prc_sein_focus__raw))
        return round(prc_sein_focus__clamped, 4)

    def validate_focus_telemetry_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify FocusTelemetry search_indexer invariants and blur_count bounds [19.0, 118.0]."""
        prc_sein_focus__issues: List[str] = []
        if not self.focus_telemetry_id:
            prc_sein_focus__issues.append("PRC-sein-01: missing focus_telemetry_id")
        if self.blur_count_sein < 19.0 or self.blur_count_sein > 118.0:
            prc_sein_focus__issues.append(f"PRC-sein-01: blur_count={self.blur_count_sein} outside [19.0, 118.0]")
        if self.proctoring_sein_stage not in PRC_SEARCH_INDEXER_STATES:
            prc_sein_focus__issues.append(f"PRC-sein-01: invalid stage {self.proctoring_sein_stage}")
        return len(prc_sein_focus__issues) == 0, prc_sein_focus__issues


class ProctoringSearchIndexerFocusTelemetryProcessor:
    """Full-Text Search Indexer processor for FocusTelemetry within Proctoring (PRC)."""

    PRC_FOCUS_TELEMETRY_LIMIT = 118
    PRC_FOCUS_TELEMETRY_FACTOR = 1.28

    def __init__(self):
        self._prc_sein_focus__registry: Dict[str, ProctoringSearchIndexerFocusTelemetryRecord] = {}
        self._prc_sein_focus__audit: List[str] = []

    def upsert_focus_telemetry_sein(self, rec_id: str, value: float, stage: str = "ARMED") -> ProctoringSearchIndexerFocusTelemetryRecord:
        """Create or update FocusTelemetry record with blur_count in search_indexer."""
        prc_sein_focus__rec = ProctoringSearchIndexerFocusTelemetryRecord(
            focus_telemetry_id=rec_id,
            proctoring_sein_stage=stage,
            blur_count_sein=float(value),
        )
        self._prc_sein_focus__registry[rec_id] = prc_sein_focus__rec
        self._prc_sein_focus__audit.append(f"PRC:sein:FocusTelemetry:{rec_id}={value:.2f}")
        return prc_sein_focus__rec

    def evaluate_focus_telemetry_cohort(self, prc_sein_focus__samples: List[float]) -> Dict[str, Any]:
        """Compute FocusTelemetry cohort dispersion and z-score outlier count."""
        if not prc_sein_focus__samples:
            return {"entity": "FocusTelemetry", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        prc_sein_focus__scaled = [round((v * self.PRC_FOCUS_TELEMETRY_FACTOR) + 2.3, 4) for v in prc_sein_focus__samples]
        prc_sein_focus__n = len(prc_sein_focus__scaled)
        prc_sein_focus__mean = sum(prc_sein_focus__scaled) / float(prc_sein_focus__n)
        prc_sein_focus__var = sum((x - prc_sein_focus__mean) ** 2 for x in prc_sein_focus__scaled) / float(prc_sein_focus__n)
        prc_sein_focus__std = math.sqrt(prc_sein_focus__var) or 1e-6
        prc_sein_focus__outliers = sum(1 for x in prc_sein_focus__scaled if abs(x - prc_sein_focus__mean) > 2.0 * prc_sein_focus__std)
        return {
            "entity": "FocusTelemetry",
            "metric": "blur_count",
            "count": prc_sein_focus__n,
            "mean": round(prc_sein_focus__mean, 4),
            "std_dev": round(prc_sein_focus__std, 4),
            "outliers": prc_sein_focus__outliers,
        }

    def filter_focus_telemetry_above_sein(self, min_blur_count: float = 19.0) -> List[ProctoringSearchIndexerFocusTelemetryRecord]:
        """Return FocusTelemetry records in search_indexer where blur_count_sein >= threshold."""
        return [r for r in self._prc_sein_focus__registry.values() if r.blur_count_sein >= min_blur_count]

    def export_focus_telemetry_snapshot_sein(self) -> str:
        """Serialize FocusTelemetry search_indexer registry state as JSON snapshot."""
        prc_sein_focus__rows = [
            {
                "id": r.focus_telemetry_id,
                "stage": r.proctoring_sein_stage,
                "blur_count": r.blur_count_sein,
                "score": r.compute_focus_telemetry_score_sein(),
            }
            for r in self._prc_sein_focus__registry.values()
        ]
        return json.dumps({"domain": "proctoring", "module": "search_indexer", "entity": "FocusTelemetry", "rows": prc_sein_focus__rows}, indent=2)

@dataclass
class ProctoringSearchIndexerFullscreenLockRecord:
    """Full-Text Search Indexer record for FullscreenLock in Proctoring (PRC)."""
    fullscreen_lock_id: str
    proctoring_sein_stage: str = "MONITORING"
    integrity_pct_sein: float = 6.5
    prc_sein_fullsc_tags: List[str] = field(default_factory=lambda: ["PRC", "sein", "fullscreen_lock"])
    prc_sein_fullsc_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_fullscreen_lock_score_sein(self, weight: float = 1.45) -> float:
        """Evaluate sein weighted integrity_pct score for FullscreenLock."""
        prc_sein_fullsc_raw = (self.integrity_pct_sein * weight) + 1.5
        prc_sein_fullsc_clamped = max(5.0, min(147.0, prc_sein_fullsc_raw))
        return round(prc_sein_fullsc_clamped, 4)

    def validate_fullscreen_lock_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify FullscreenLock search_indexer invariants and integrity_pct bounds [5.0, 147.0]."""
        prc_sein_fullsc_issues: List[str] = []
        if not self.fullscreen_lock_id:
            prc_sein_fullsc_issues.append("PRC-sein-02: missing fullscreen_lock_id")
        if self.integrity_pct_sein < 5.0 or self.integrity_pct_sein > 147.0:
            prc_sein_fullsc_issues.append(f"PRC-sein-02: integrity_pct={self.integrity_pct_sein} outside [5.0, 147.0]")
        if self.proctoring_sein_stage not in PRC_SEARCH_INDEXER_STATES:
            prc_sein_fullsc_issues.append(f"PRC-sein-02: invalid stage {self.proctoring_sein_stage}")
        return len(prc_sein_fullsc_issues) == 0, prc_sein_fullsc_issues


class ProctoringSearchIndexerFullscreenLockProcessor:
    """Full-Text Search Indexer processor for FullscreenLock within Proctoring (PRC)."""

    PRC_FULLSCREEN_LOCK_LIMIT = 147
    PRC_FULLSCREEN_LOCK_FACTOR = 1.45

    def __init__(self):
        self._prc_sein_fullsc_registry: Dict[str, ProctoringSearchIndexerFullscreenLockRecord] = {}
        self._prc_sein_fullsc_audit: List[str] = []

    def upsert_fullscreen_lock_sein(self, rec_id: str, value: float, stage: str = "MONITORING") -> ProctoringSearchIndexerFullscreenLockRecord:
        """Create or update FullscreenLock record with integrity_pct in search_indexer."""
        prc_sein_fullsc_rec = ProctoringSearchIndexerFullscreenLockRecord(
            fullscreen_lock_id=rec_id,
            proctoring_sein_stage=stage,
            integrity_pct_sein=float(value),
        )
        self._prc_sein_fullsc_registry[rec_id] = prc_sein_fullsc_rec
        self._prc_sein_fullsc_audit.append(f"PRC:sein:FullscreenLock:{rec_id}={value:.2f}")
        return prc_sein_fullsc_rec

    def smooth_fullscreen_lock_series(self, prc_sein_fullsc_series: List[float], alpha: float = 0.24) -> Dict[str, Any]:
        """Apply exponential smoothing over FullscreenLock integrity_pct time series."""
        if not prc_sein_fullsc_series:
            return {"entity": "FullscreenLock", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        prc_sein_fullsc_ema = prc_sein_fullsc_series[0] * self.PRC_FULLSCREEN_LOCK_FACTOR
        prc_sein_fullsc_prev = prc_sein_fullsc_ema
        for prc_sein_fullsc_pt in prc_sein_fullsc_series[1:]:
            prc_sein_fullsc_prev = prc_sein_fullsc_ema
            prc_sein_fullsc_adj = (prc_sein_fullsc_pt * self.PRC_FULLSCREEN_LOCK_FACTOR) + 1.5
            prc_sein_fullsc_ema = (alpha * prc_sein_fullsc_adj) + ((1.0 - alpha) * prc_sein_fullsc_ema)
        return {
            "entity": "FullscreenLock",
            "metric": "integrity_pct",
            "ema": round(prc_sein_fullsc_ema, 4),
            "slope": round(prc_sein_fullsc_ema - prc_sein_fullsc_prev, 4),
        }

    def filter_fullscreen_lock_above_sein(self, min_integrity_pct: float = 8.5) -> List[ProctoringSearchIndexerFullscreenLockRecord]:
        """Return FullscreenLock records in search_indexer where integrity_pct_sein >= threshold."""
        return [r for r in self._prc_sein_fullsc_registry.values() if r.integrity_pct_sein >= min_integrity_pct]

    def export_fullscreen_lock_snapshot_sein(self) -> str:
        """Serialize FullscreenLock search_indexer registry state as JSON snapshot."""
        prc_sein_fullsc_rows = [
            {
                "id": r.fullscreen_lock_id,
                "stage": r.proctoring_sein_stage,
                "integrity_pct": r.integrity_pct_sein,
                "score": r.compute_fullscreen_lock_score_sein(),
            }
            for r in self._prc_sein_fullsc_registry.values()
        ]
        return json.dumps({"domain": "proctoring", "module": "search_indexer", "entity": "FullscreenLock", "rows": prc_sein_fullsc_rows}, indent=2)

@dataclass
class ProctoringSearchIndexerSnapshotPulseRecord:
    """Full-Text Search Indexer record for SnapshotPulse in Proctoring (PRC)."""
    snapshot_pulse_id: str
    proctoring_sein_stage: str = "WARNED"
    idle_seconds_sein: float = 16.7
    prc_sein_snapsh_tags: List[str] = field(default_factory=lambda: ["PRC", "sein", "snapshot_pulse"])
    prc_sein_snapsh_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_snapshot_pulse_score_sein(self, weight: float = 1.62) -> float:
        """Evaluate sein weighted idle_seconds score for SnapshotPulse."""
        prc_sein_snapsh_raw = (self.idle_seconds_sein * weight) + 0.7
        prc_sein_snapsh_clamped = max(16.0, min(176.0, prc_sein_snapsh_raw))
        return round(prc_sein_snapsh_clamped, 4)

    def validate_snapshot_pulse_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify SnapshotPulse search_indexer invariants and idle_seconds bounds [16.0, 176.0]."""
        prc_sein_snapsh_issues: List[str] = []
        if not self.snapshot_pulse_id:
            prc_sein_snapsh_issues.append("PRC-sein-03: missing snapshot_pulse_id")
        if self.idle_seconds_sein < 16.0 or self.idle_seconds_sein > 176.0:
            prc_sein_snapsh_issues.append(f"PRC-sein-03: idle_seconds={self.idle_seconds_sein} outside [16.0, 176.0]")
        if self.proctoring_sein_stage not in PRC_SEARCH_INDEXER_STATES:
            prc_sein_snapsh_issues.append(f"PRC-sein-03: invalid stage {self.proctoring_sein_stage}")
        return len(prc_sein_snapsh_issues) == 0, prc_sein_snapsh_issues


class ProctoringSearchIndexerSnapshotPulseProcessor:
    """Full-Text Search Indexer processor for SnapshotPulse within Proctoring (PRC)."""

    PRC_SNAPSHOT_PULSE_LIMIT = 176
    PRC_SNAPSHOT_PULSE_FACTOR = 1.62

    def __init__(self):
        self._prc_sein_snapsh_registry: Dict[str, ProctoringSearchIndexerSnapshotPulseRecord] = {}
        self._prc_sein_snapsh_audit: List[str] = []

    def upsert_snapshot_pulse_sein(self, rec_id: str, value: float, stage: str = "WARNED") -> ProctoringSearchIndexerSnapshotPulseRecord:
        """Create or update SnapshotPulse record with idle_seconds in search_indexer."""
        prc_sein_snapsh_rec = ProctoringSearchIndexerSnapshotPulseRecord(
            snapshot_pulse_id=rec_id,
            proctoring_sein_stage=stage,
            idle_seconds_sein=float(value),
        )
        self._prc_sein_snapsh_registry[rec_id] = prc_sein_snapsh_rec
        self._prc_sein_snapsh_audit.append(f"PRC:sein:SnapshotPulse:{rec_id}={value:.2f}")
        return prc_sein_snapsh_rec

    def quantiles_snapshot_pulse_band(self, prc_sein_snapsh_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for SnapshotPulse idle_seconds."""
        if not prc_sein_snapsh_values:
            return {"entity": "SnapshotPulse", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        prc_sein_snapsh_sorted = sorted(round(v * self.PRC_SNAPSHOT_PULSE_FACTOR + 0.7, 4) for v in prc_sein_snapsh_values)
        prc_sein_snapsh_k = len(prc_sein_snapsh_sorted) - 1
        prc_sein_snapsh_p25 = prc_sein_snapsh_sorted[int(0.25 * prc_sein_snapsh_k)]
        prc_sein_snapsh_p50 = prc_sein_snapsh_sorted[int(0.50 * prc_sein_snapsh_k)]
        prc_sein_snapsh_p90 = prc_sein_snapsh_sorted[int(0.90 * prc_sein_snapsh_k)]
        return {
            "entity": "SnapshotPulse",
            "metric": "idle_seconds",
            "p25": prc_sein_snapsh_p25,
            "p50": prc_sein_snapsh_p50,
            "p90": prc_sein_snapsh_p90,
        }

    def filter_snapshot_pulse_above_sein(self, min_idle_seconds: float = 23.0) -> List[ProctoringSearchIndexerSnapshotPulseRecord]:
        """Return SnapshotPulse records in search_indexer where idle_seconds_sein >= threshold."""
        return [r for r in self._prc_sein_snapsh_registry.values() if r.idle_seconds_sein >= min_idle_seconds]

    def export_snapshot_pulse_snapshot_sein(self) -> str:
        """Serialize SnapshotPulse search_indexer registry state as JSON snapshot."""
        prc_sein_snapsh_rows = [
            {
                "id": r.snapshot_pulse_id,
                "stage": r.proctoring_sein_stage,
                "idle_seconds": r.idle_seconds_sein,
                "score": r.compute_snapshot_pulse_score_sein(),
            }
            for r in self._prc_sein_snapsh_registry.values()
        ]
        return json.dumps({"domain": "proctoring", "module": "search_indexer", "entity": "SnapshotPulse", "rows": prc_sein_snapsh_rows}, indent=2)

@dataclass
class ProctoringSearchIndexerIntegrityIndexRecord:
    """Full-Text Search Indexer record for IntegrityIndex in Proctoring (PRC)."""
    integrity_index_id: str
    proctoring_sein_stage: str = "CONCLUDED"
    risk_score_sein: float = 6.6
    prc_sein_integr_tags: List[str] = field(default_factory=lambda: ["PRC", "sein", "integrity_index"])
    prc_sein_integr_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_integrity_index_score_sein(self, weight: float = 1.79) -> float:
        """Evaluate sein weighted risk_score score for IntegrityIndex."""
        prc_sein_integr_raw = (self.risk_score_sein * weight) + 4.6
        prc_sein_integr_clamped = max(2.0, min(55.0, prc_sein_integr_raw))
        return round(prc_sein_integr_clamped, 4)

    def validate_integrity_index_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify IntegrityIndex search_indexer invariants and risk_score bounds [2.0, 55.0]."""
        prc_sein_integr_issues: List[str] = []
        if not self.integrity_index_id:
            prc_sein_integr_issues.append("PRC-sein-04: missing integrity_index_id")
        if self.risk_score_sein < 2.0 or self.risk_score_sein > 55.0:
            prc_sein_integr_issues.append(f"PRC-sein-04: risk_score={self.risk_score_sein} outside [2.0, 55.0]")
        if self.proctoring_sein_stage not in PRC_SEARCH_INDEXER_STATES:
            prc_sein_integr_issues.append(f"PRC-sein-04: invalid stage {self.proctoring_sein_stage}")
        return len(prc_sein_integr_issues) == 0, prc_sein_integr_issues


class ProctoringSearchIndexerIntegrityIndexProcessor:
    """Full-Text Search Indexer processor for IntegrityIndex within Proctoring (PRC)."""

    PRC_INTEGRITY_INDEX_LIMIT = 55
    PRC_INTEGRITY_INDEX_FACTOR = 1.79

    def __init__(self):
        self._prc_sein_integr_registry: Dict[str, ProctoringSearchIndexerIntegrityIndexRecord] = {}
        self._prc_sein_integr_audit: List[str] = []

    def upsert_integrity_index_sein(self, rec_id: str, value: float, stage: str = "CONCLUDED") -> ProctoringSearchIndexerIntegrityIndexRecord:
        """Create or update IntegrityIndex record with risk_score in search_indexer."""
        prc_sein_integr_rec = ProctoringSearchIndexerIntegrityIndexRecord(
            integrity_index_id=rec_id,
            proctoring_sein_stage=stage,
            risk_score_sein=float(value),
        )
        self._prc_sein_integr_registry[rec_id] = prc_sein_integr_rec
        self._prc_sein_integr_audit.append(f"PRC:sein:IntegrityIndex:{rec_id}={value:.2f}")
        return prc_sein_integr_rec

    def audit_integrity_index_drift(self, prc_sein_integr_obs: List[float]) -> Dict[str, Any]:
        """Evaluate IntegrityIndex threshold drift and integrity digest."""
        prc_sein_integr_breaches = [x for x in prc_sein_integr_obs if x < 2.0 or x > 55.0]
        prc_sein_integr_digest_src = f"PRC:sein:IntegrityIndex:{len(prc_sein_integr_obs)}:{len(prc_sein_integr_breaches)}"
        prc_sein_integr_digest = hashlib.sha256(prc_sein_integr_digest_src.encode("utf-8")).hexdigest()[:16]
        prc_sein_integr_ratio = round(len(prc_sein_integr_breaches) / float(len(prc_sein_integr_obs)), 4) if prc_sein_integr_obs else 0.0
        return {
            "entity": "IntegrityIndex",
            "total": len(prc_sein_integr_obs),
            "breaches": len(prc_sein_integr_breaches),
            "breach_ratio": prc_sein_integr_ratio,
            "digest": prc_sein_integr_digest,
        }

    def filter_integrity_index_above_sein(self, min_risk_score: float = 12.5) -> List[ProctoringSearchIndexerIntegrityIndexRecord]:
        """Return IntegrityIndex records in search_indexer where risk_score_sein >= threshold."""
        return [r for r in self._prc_sein_integr_registry.values() if r.risk_score_sein >= min_risk_score]

    def export_integrity_index_snapshot_sein(self) -> str:
        """Serialize IntegrityIndex search_indexer registry state as JSON snapshot."""
        prc_sein_integr_rows = [
            {
                "id": r.integrity_index_id,
                "stage": r.proctoring_sein_stage,
                "risk_score": r.risk_score_sein,
                "score": r.compute_integrity_index_score_sein(),
            }
            for r in self._prc_sein_integr_registry.values()
        ]
        return json.dumps({"domain": "proctoring", "module": "search_indexer", "entity": "IntegrityIndex", "rows": prc_sein_integr_rows}, indent=2)

@dataclass
class ProctoringSearchIndexerDeviceFingerRecord:
    """Full-Text Search Indexer record for DeviceFinger in Proctoring (PRC)."""
    device_finger_id: str
    proctoring_sein_stage: str = "ARMED"
    blur_count_sein: float = 16.8
    prc_sein_device_tags: List[str] = field(default_factory=lambda: ["PRC", "sein", "device_finger"])
    prc_sein_device_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_device_finger_score_sein(self, weight: float = 1.11) -> float:
        """Evaluate sein weighted blur_count score for DeviceFinger."""
        prc_sein_device_raw = (self.blur_count_sein * weight) + 3.8
        prc_sein_device_clamped = max(13.0, min(84.0, prc_sein_device_raw))
        return round(prc_sein_device_clamped, 4)

    def validate_device_finger_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify DeviceFinger search_indexer invariants and blur_count bounds [13.0, 84.0]."""
        prc_sein_device_issues: List[str] = []
        if not self.device_finger_id:
            prc_sein_device_issues.append("PRC-sein-05: missing device_finger_id")
        if self.blur_count_sein < 13.0 or self.blur_count_sein > 84.0:
            prc_sein_device_issues.append(f"PRC-sein-05: blur_count={self.blur_count_sein} outside [13.0, 84.0]")
        if self.proctoring_sein_stage not in PRC_SEARCH_INDEXER_STATES:
            prc_sein_device_issues.append(f"PRC-sein-05: invalid stage {self.proctoring_sein_stage}")
        return len(prc_sein_device_issues) == 0, prc_sein_device_issues


class ProctoringSearchIndexerDeviceFingerProcessor:
    """Full-Text Search Indexer processor for DeviceFinger within Proctoring (PRC)."""

    PRC_DEVICE_FINGER_LIMIT = 84
    PRC_DEVICE_FINGER_FACTOR = 1.11

    def __init__(self):
        self._prc_sein_device_registry: Dict[str, ProctoringSearchIndexerDeviceFingerRecord] = {}
        self._prc_sein_device_audit: List[str] = []

    def upsert_device_finger_sein(self, rec_id: str, value: float, stage: str = "ARMED") -> ProctoringSearchIndexerDeviceFingerRecord:
        """Create or update DeviceFinger record with blur_count in search_indexer."""
        prc_sein_device_rec = ProctoringSearchIndexerDeviceFingerRecord(
            device_finger_id=rec_id,
            proctoring_sein_stage=stage,
            blur_count_sein=float(value),
        )
        self._prc_sein_device_registry[rec_id] = prc_sein_device_rec
        self._prc_sein_device_audit.append(f"PRC:sein:DeviceFinger:{rec_id}={value:.2f}")
        return prc_sein_device_rec

    def entropy_device_finger_buckets(self, prc_sein_device_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for DeviceFinger."""
        if not prc_sein_device_points:
            return {"entity": "DeviceFinger", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        prc_sein_device_lo, prc_sein_device_hi = min(prc_sein_device_points), max(prc_sein_device_points)
        prc_sein_device_span = (prc_sein_device_hi - prc_sein_device_lo) or 1.0
        prc_sein_device_hist = [0] * bins
        for prc_sein_device_p in prc_sein_device_points:
            prc_sein_device_bi = min(bins - 1, int(((prc_sein_device_p - prc_sein_device_lo) / prc_sein_device_span) * bins))
            prc_sein_device_hist[prc_sein_device_bi] += 1
        prc_sein_device_tot = float(len(prc_sein_device_points))
        prc_sein_device_ent = -sum((c / prc_sein_device_tot) * math.log2(c / prc_sein_device_tot) for c in prc_sein_device_hist if c > 0)
        return {
            "entity": "DeviceFinger",
            "bins": prc_sein_device_hist,
            "entropy": round(prc_sein_device_ent, 4),
        }

    def filter_device_finger_above_sein(self, min_blur_count: float = 27.0) -> List[ProctoringSearchIndexerDeviceFingerRecord]:
        """Return DeviceFinger records in search_indexer where blur_count_sein >= threshold."""
        return [r for r in self._prc_sein_device_registry.values() if r.blur_count_sein >= min_blur_count]

    def export_device_finger_snapshot_sein(self) -> str:
        """Serialize DeviceFinger search_indexer registry state as JSON snapshot."""
        prc_sein_device_rows = [
            {
                "id": r.device_finger_id,
                "stage": r.proctoring_sein_stage,
                "blur_count": r.blur_count_sein,
                "score": r.compute_device_finger_score_sein(),
            }
            for r in self._prc_sein_device_registry.values()
        ]
        return json.dumps({"domain": "proctoring", "module": "search_indexer", "entity": "DeviceFinger", "rows": prc_sein_device_rows}, indent=2)

@dataclass
class ProctoringSearchIndexerAlertEventRecord:
    """Full-Text Search Indexer record for AlertEvent in Proctoring (PRC)."""
    alert_event_id: str
    proctoring_sein_stage: str = "MONITORING"
    integrity_pct_sein: float = 27.0
    prc_sein_alert__tags: List[str] = field(default_factory=lambda: ["PRC", "sein", "alert_event"])
    prc_sein_alert__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_alert_event_score_sein(self, weight: float = 1.28) -> float:
        """Evaluate sein weighted integrity_pct score for AlertEvent."""
        prc_sein_alert__raw = (self.integrity_pct_sein * weight) + 3.0
        prc_sein_alert__clamped = max(24.0, min(113.0, prc_sein_alert__raw))
        return round(prc_sein_alert__clamped, 4)

    def validate_alert_event_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify AlertEvent search_indexer invariants and integrity_pct bounds [24.0, 113.0]."""
        prc_sein_alert__issues: List[str] = []
        if not self.alert_event_id:
            prc_sein_alert__issues.append("PRC-sein-06: missing alert_event_id")
        if self.integrity_pct_sein < 24.0 or self.integrity_pct_sein > 113.0:
            prc_sein_alert__issues.append(f"PRC-sein-06: integrity_pct={self.integrity_pct_sein} outside [24.0, 113.0]")
        if self.proctoring_sein_stage not in PRC_SEARCH_INDEXER_STATES:
            prc_sein_alert__issues.append(f"PRC-sein-06: invalid stage {self.proctoring_sein_stage}")
        return len(prc_sein_alert__issues) == 0, prc_sein_alert__issues


class ProctoringSearchIndexerAlertEventProcessor:
    """Full-Text Search Indexer processor for AlertEvent within Proctoring (PRC)."""

    PRC_ALERT_EVENT_LIMIT = 113
    PRC_ALERT_EVENT_FACTOR = 1.28

    def __init__(self):
        self._prc_sein_alert__registry: Dict[str, ProctoringSearchIndexerAlertEventRecord] = {}
        self._prc_sein_alert__audit: List[str] = []

    def upsert_alert_event_sein(self, rec_id: str, value: float, stage: str = "MONITORING") -> ProctoringSearchIndexerAlertEventRecord:
        """Create or update AlertEvent record with integrity_pct in search_indexer."""
        prc_sein_alert__rec = ProctoringSearchIndexerAlertEventRecord(
            alert_event_id=rec_id,
            proctoring_sein_stage=stage,
            integrity_pct_sein=float(value),
        )
        self._prc_sein_alert__registry[rec_id] = prc_sein_alert__rec
        self._prc_sein_alert__audit.append(f"PRC:sein:AlertEvent:{rec_id}={value:.2f}")
        return prc_sein_alert__rec

    def evaluate_alert_event_cohort(self, prc_sein_alert__samples: List[float]) -> Dict[str, Any]:
        """Compute AlertEvent cohort dispersion and z-score outlier count."""
        if not prc_sein_alert__samples:
            return {"entity": "AlertEvent", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        prc_sein_alert__scaled = [round((v * self.PRC_ALERT_EVENT_FACTOR) + 3.0, 4) for v in prc_sein_alert__samples]
        prc_sein_alert__n = len(prc_sein_alert__scaled)
        prc_sein_alert__mean = sum(prc_sein_alert__scaled) / float(prc_sein_alert__n)
        prc_sein_alert__var = sum((x - prc_sein_alert__mean) ** 2 for x in prc_sein_alert__scaled) / float(prc_sein_alert__n)
        prc_sein_alert__std = math.sqrt(prc_sein_alert__var) or 1e-6
        prc_sein_alert__outliers = sum(1 for x in prc_sein_alert__scaled if abs(x - prc_sein_alert__mean) > 2.0 * prc_sein_alert__std)
        return {
            "entity": "AlertEvent",
            "metric": "integrity_pct",
            "count": prc_sein_alert__n,
            "mean": round(prc_sein_alert__mean, 4),
            "std_dev": round(prc_sein_alert__std, 4),
            "outliers": prc_sein_alert__outliers,
        }

    def filter_alert_event_above_sein(self, min_integrity_pct: float = 41.5) -> List[ProctoringSearchIndexerAlertEventRecord]:
        """Return AlertEvent records in search_indexer where integrity_pct_sein >= threshold."""
        return [r for r in self._prc_sein_alert__registry.values() if r.integrity_pct_sein >= min_integrity_pct]

    def export_alert_event_snapshot_sein(self) -> str:
        """Serialize AlertEvent search_indexer registry state as JSON snapshot."""
        prc_sein_alert__rows = [
            {
                "id": r.alert_event_id,
                "stage": r.proctoring_sein_stage,
                "integrity_pct": r.integrity_pct_sein,
                "score": r.compute_alert_event_score_sein(),
            }
            for r in self._prc_sein_alert__registry.values()
        ]
        return json.dumps({"domain": "proctoring", "module": "search_indexer", "entity": "AlertEvent", "rows": prc_sein_alert__rows}, indent=2)
