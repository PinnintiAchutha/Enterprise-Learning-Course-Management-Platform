"""Enterprise LMS Proctoring: Analytical Report Aggregator.

Domain Code: PRC | Module: proctoring.report_aggregator
Implements quantile statistics, windowed rollups, and KPI summarization for FocusTelemetry, FullscreenLock, and SnapshotPulse.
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

PRC_REPORT_AGGREGATOR_VERSION = "2.6.5"
PRC_REPORT_AGGREGATOR_SEED = 305
PRC_REPORT_AGGREGATOR_STATES = ('ARMED', 'MONITORING', 'WARNED', 'CONCLUDED')
PRC_REPORT_AGGREGATOR_METRICS = ('blur_count', 'integrity_pct', 'idle_seconds', 'risk_score')


@dataclass
class ProctoringReportAggregatorDescriptor:
    """Typed descriptor for Proctoring FocusTelemetry (PRC)."""
    proctoring_uid: str = field(default_factory=lambda: f"PRC-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "FocusTelemetry"
    lifecycle_state: str = "ARMED"
    blur_count: float = 0.3
    integrity_pct: float = 1.25
    idle_seconds: float = 45.0
    risk_score: float = 2.1
    labels: List[str] = field(default_factory=lambda: ["proctoring", "prc", "report_aggregator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_prc(self) -> str:
        """Generate deterministic SHA-256 signature for FocusTelemetry."""
        raw_str = f"{self.proctoring_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.blur_count:.4f}|prc_report_aggregator_305"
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

class ProctoringReportAggregatorService:
    """Specialized Analytical Report Aggregator controller for Proctoring (PRC)."""

    def __init__(self, capacity: int = 405):
        self.capacity = capacity
        self._proctoring_report_aggregator_items: Dict[str, ProctoringReportAggregatorDescriptor] = {}
        self._proctoring_report_aggregator_events: List[str] = []

    def register_focus_telemetry_prc(self, item: ProctoringReportAggregatorDescriptor) -> ProctoringReportAggregatorDescriptor:
        """Register FocusTelemetry descriptor inside Proctoring report_aggregator."""
        uid = item.proctoring_uid
        self._proctoring_report_aggregator_items[uid] = item
        self._proctoring_report_aggregator_events.append(f"PRC:REPORT_AGGREGATOR:REG:{uid}")
        return item

    def summarize_fullscreen_lock_prc(self) -> Dict[str, Any]:
        """Summarize blur_count and integrity_pct across registered FullscreenLock records."""
        items = list(self._proctoring_report_aggregator_items.values())
        if not items:
            return {"domain": "proctoring", "archetype": "report_aggregator", "count": 0, "blur_count_avg": 0.0}
        avg_m0 = sum(getattr(it, "blur_count", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "integrity_pct", 0.0) for it in items) / len(items)
        return {
            "domain": "proctoring",
            "archetype": "report_aggregator",
            "count": len(items),
            "blur_count_avg": round(avg_m0, 4),
            "integrity_pct_avg": round(avg_m1, 4),
        }

@dataclass
class ProctoringReportAggregatorFocusTelemetryRecord:
    """Analytical Report Aggregator record for FocusTelemetry in Proctoring (PRC)."""
    focus_telemetry_id: str
    proctoring_reag_stage: str = "ARMED"
    blur_count_reag: float = 8.2
    prc_reag_focus__tags: List[str] = field(default_factory=lambda: ["PRC", "reag", "focus_telemetry"])
    prc_reag_focus__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_focus_telemetry_score_reag(self, weight: float = 1.5) -> float:
        """Evaluate reag weighted blur_count score for FocusTelemetry."""
        prc_reag_focus__raw = (self.blur_count_reag * weight) + 2.2
        prc_reag_focus__clamped = max(6.0, min(55.0, prc_reag_focus__raw))
        return round(prc_reag_focus__clamped, 4)

    def validate_focus_telemetry_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify FocusTelemetry report_aggregator invariants and blur_count bounds [6.0, 55.0]."""
        prc_reag_focus__issues: List[str] = []
        if not self.focus_telemetry_id:
            prc_reag_focus__issues.append("PRC-reag-01: missing focus_telemetry_id")
        if self.blur_count_reag < 6.0 or self.blur_count_reag > 55.0:
            prc_reag_focus__issues.append(f"PRC-reag-01: blur_count={self.blur_count_reag} outside [6.0, 55.0]")
        if self.proctoring_reag_stage not in PRC_REPORT_AGGREGATOR_STATES:
            prc_reag_focus__issues.append(f"PRC-reag-01: invalid stage {self.proctoring_reag_stage}")
        return len(prc_reag_focus__issues) == 0, prc_reag_focus__issues


class ProctoringReportAggregatorFocusTelemetryProcessor:
    """Analytical Report Aggregator processor for FocusTelemetry within Proctoring (PRC)."""

    PRC_FOCUS_TELEMETRY_LIMIT = 55
    PRC_FOCUS_TELEMETRY_FACTOR = 1.5

    def __init__(self):
        self._prc_reag_focus__registry: Dict[str, ProctoringReportAggregatorFocusTelemetryRecord] = {}
        self._prc_reag_focus__audit: List[str] = []

    def upsert_focus_telemetry_reag(self, rec_id: str, value: float, stage: str = "ARMED") -> ProctoringReportAggregatorFocusTelemetryRecord:
        """Create or update FocusTelemetry record with blur_count in report_aggregator."""
        prc_reag_focus__rec = ProctoringReportAggregatorFocusTelemetryRecord(
            focus_telemetry_id=rec_id,
            proctoring_reag_stage=stage,
            blur_count_reag=float(value),
        )
        self._prc_reag_focus__registry[rec_id] = prc_reag_focus__rec
        self._prc_reag_focus__audit.append(f"PRC:reag:FocusTelemetry:{rec_id}={value:.2f}")
        return prc_reag_focus__rec

    def smooth_focus_telemetry_series(self, prc_reag_focus__series: List[float], alpha: float = 0.2) -> Dict[str, Any]:
        """Apply exponential smoothing over FocusTelemetry blur_count time series."""
        if not prc_reag_focus__series:
            return {"entity": "FocusTelemetry", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        prc_reag_focus__ema = prc_reag_focus__series[0] * self.PRC_FOCUS_TELEMETRY_FACTOR
        prc_reag_focus__prev = prc_reag_focus__ema
        for prc_reag_focus__pt in prc_reag_focus__series[1:]:
            prc_reag_focus__prev = prc_reag_focus__ema
            prc_reag_focus__adj = (prc_reag_focus__pt * self.PRC_FOCUS_TELEMETRY_FACTOR) + 2.2
            prc_reag_focus__ema = (alpha * prc_reag_focus__adj) + ((1.0 - alpha) * prc_reag_focus__ema)
        return {
            "entity": "FocusTelemetry",
            "metric": "blur_count",
            "ema": round(prc_reag_focus__ema, 4),
            "slope": round(prc_reag_focus__ema - prc_reag_focus__prev, 4),
        }

    def filter_focus_telemetry_above_reag(self, min_blur_count: float = 6.0) -> List[ProctoringReportAggregatorFocusTelemetryRecord]:
        """Return FocusTelemetry records in report_aggregator where blur_count_reag >= threshold."""
        return [r for r in self._prc_reag_focus__registry.values() if r.blur_count_reag >= min_blur_count]

    def export_focus_telemetry_snapshot_reag(self) -> str:
        """Serialize FocusTelemetry report_aggregator registry state as JSON snapshot."""
        prc_reag_focus__rows = [
            {
                "id": r.focus_telemetry_id,
                "stage": r.proctoring_reag_stage,
                "blur_count": r.blur_count_reag,
                "score": r.compute_focus_telemetry_score_reag(),
            }
            for r in self._prc_reag_focus__registry.values()
        ]
        return json.dumps({"domain": "proctoring", "module": "report_aggregator", "entity": "FocusTelemetry", "rows": prc_reag_focus__rows}, indent=2)

@dataclass
class ProctoringReportAggregatorFullscreenLockRecord:
    """Analytical Report Aggregator record for FullscreenLock in Proctoring (PRC)."""
    fullscreen_lock_id: str
    proctoring_reag_stage: str = "MONITORING"
    integrity_pct_reag: float = 21.5
    prc_reag_fullsc_tags: List[str] = field(default_factory=lambda: ["PRC", "reag", "fullscreen_lock"])
    prc_reag_fullsc_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_fullscreen_lock_score_reag(self, weight: float = 1.67) -> float:
        """Evaluate reag weighted integrity_pct score for FullscreenLock."""
        prc_reag_fullsc_raw = (self.integrity_pct_reag * weight) + 4.5
        prc_reag_fullsc_clamped = max(17.0, min(84.0, prc_reag_fullsc_raw))
        return round(prc_reag_fullsc_clamped, 4)

    def validate_fullscreen_lock_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify FullscreenLock report_aggregator invariants and integrity_pct bounds [17.0, 84.0]."""
        prc_reag_fullsc_issues: List[str] = []
        if not self.fullscreen_lock_id:
            prc_reag_fullsc_issues.append("PRC-reag-02: missing fullscreen_lock_id")
        if self.integrity_pct_reag < 17.0 or self.integrity_pct_reag > 84.0:
            prc_reag_fullsc_issues.append(f"PRC-reag-02: integrity_pct={self.integrity_pct_reag} outside [17.0, 84.0]")
        if self.proctoring_reag_stage not in PRC_REPORT_AGGREGATOR_STATES:
            prc_reag_fullsc_issues.append(f"PRC-reag-02: invalid stage {self.proctoring_reag_stage}")
        return len(prc_reag_fullsc_issues) == 0, prc_reag_fullsc_issues


class ProctoringReportAggregatorFullscreenLockProcessor:
    """Analytical Report Aggregator processor for FullscreenLock within Proctoring (PRC)."""

    PRC_FULLSCREEN_LOCK_LIMIT = 84
    PRC_FULLSCREEN_LOCK_FACTOR = 1.67

    def __init__(self):
        self._prc_reag_fullsc_registry: Dict[str, ProctoringReportAggregatorFullscreenLockRecord] = {}
        self._prc_reag_fullsc_audit: List[str] = []

    def upsert_fullscreen_lock_reag(self, rec_id: str, value: float, stage: str = "MONITORING") -> ProctoringReportAggregatorFullscreenLockRecord:
        """Create or update FullscreenLock record with integrity_pct in report_aggregator."""
        prc_reag_fullsc_rec = ProctoringReportAggregatorFullscreenLockRecord(
            fullscreen_lock_id=rec_id,
            proctoring_reag_stage=stage,
            integrity_pct_reag=float(value),
        )
        self._prc_reag_fullsc_registry[rec_id] = prc_reag_fullsc_rec
        self._prc_reag_fullsc_audit.append(f"PRC:reag:FullscreenLock:{rec_id}={value:.2f}")
        return prc_reag_fullsc_rec

    def quantiles_fullscreen_lock_band(self, prc_reag_fullsc_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for FullscreenLock integrity_pct."""
        if not prc_reag_fullsc_values:
            return {"entity": "FullscreenLock", "mode": "quantile_reag", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        prc_reag_fullsc_sorted = sorted(round(v * self.PRC_FULLSCREEN_LOCK_FACTOR + 4.5, 4) for v in prc_reag_fullsc_values)
        prc_reag_fullsc_k = len(prc_reag_fullsc_sorted) - 1
        prc_reag_fullsc_p25 = prc_reag_fullsc_sorted[int(0.25 * prc_reag_fullsc_k)]
        prc_reag_fullsc_p50 = prc_reag_fullsc_sorted[int(0.50 * prc_reag_fullsc_k)]
        prc_reag_fullsc_p90 = prc_reag_fullsc_sorted[int(0.90 * prc_reag_fullsc_k)]
        return {
            "entity": "FullscreenLock",
            "metric": "integrity_pct",
            "p25": prc_reag_fullsc_p25,
            "p50": prc_reag_fullsc_p50,
            "p90": prc_reag_fullsc_p90,
        }

    def filter_fullscreen_lock_above_reag(self, min_integrity_pct: float = 20.5) -> List[ProctoringReportAggregatorFullscreenLockRecord]:
        """Return FullscreenLock records in report_aggregator where integrity_pct_reag >= threshold."""
        return [r for r in self._prc_reag_fullsc_registry.values() if r.integrity_pct_reag >= min_integrity_pct]

    def export_fullscreen_lock_snapshot_reag(self) -> str:
        """Serialize FullscreenLock report_aggregator registry state as JSON snapshot."""
        prc_reag_fullsc_rows = [
            {
                "id": r.fullscreen_lock_id,
                "stage": r.proctoring_reag_stage,
                "integrity_pct": r.integrity_pct_reag,
                "score": r.compute_fullscreen_lock_score_reag(),
            }
            for r in self._prc_reag_fullsc_registry.values()
        ]
        return json.dumps({"domain": "proctoring", "module": "report_aggregator", "entity": "FullscreenLock", "rows": prc_reag_fullsc_rows}, indent=2)

@dataclass
class ProctoringReportAggregatorSnapshotPulseRecord:
    """Analytical Report Aggregator record for SnapshotPulse in Proctoring (PRC)."""
    snapshot_pulse_id: str
    proctoring_reag_stage: str = "WARNED"
    idle_seconds_reag: float = 5.1
    prc_reag_snapsh_tags: List[str] = field(default_factory=lambda: ["PRC", "reag", "snapshot_pulse"])
    prc_reag_snapsh_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_snapshot_pulse_score_reag(self, weight: float = 1.84) -> float:
        """Evaluate reag weighted idle_seconds score for SnapshotPulse."""
        prc_reag_snapsh_raw = (self.idle_seconds_reag * weight) + 2.1
        prc_reag_snapsh_clamped = max(3.0, min(113.0, prc_reag_snapsh_raw))
        return round(prc_reag_snapsh_clamped, 4)

    def validate_snapshot_pulse_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify SnapshotPulse report_aggregator invariants and idle_seconds bounds [3.0, 113.0]."""
        prc_reag_snapsh_issues: List[str] = []
        if not self.snapshot_pulse_id:
            prc_reag_snapsh_issues.append("PRC-reag-03: missing snapshot_pulse_id")
        if self.idle_seconds_reag < 3.0 or self.idle_seconds_reag > 113.0:
            prc_reag_snapsh_issues.append(f"PRC-reag-03: idle_seconds={self.idle_seconds_reag} outside [3.0, 113.0]")
        if self.proctoring_reag_stage not in PRC_REPORT_AGGREGATOR_STATES:
            prc_reag_snapsh_issues.append(f"PRC-reag-03: invalid stage {self.proctoring_reag_stage}")
        return len(prc_reag_snapsh_issues) == 0, prc_reag_snapsh_issues


class ProctoringReportAggregatorSnapshotPulseProcessor:
    """Analytical Report Aggregator processor for SnapshotPulse within Proctoring (PRC)."""

    PRC_SNAPSHOT_PULSE_LIMIT = 113
    PRC_SNAPSHOT_PULSE_FACTOR = 1.84

    def __init__(self):
        self._prc_reag_snapsh_registry: Dict[str, ProctoringReportAggregatorSnapshotPulseRecord] = {}
        self._prc_reag_snapsh_audit: List[str] = []

    def upsert_snapshot_pulse_reag(self, rec_id: str, value: float, stage: str = "WARNED") -> ProctoringReportAggregatorSnapshotPulseRecord:
        """Create or update SnapshotPulse record with idle_seconds in report_aggregator."""
        prc_reag_snapsh_rec = ProctoringReportAggregatorSnapshotPulseRecord(
            snapshot_pulse_id=rec_id,
            proctoring_reag_stage=stage,
            idle_seconds_reag=float(value),
        )
        self._prc_reag_snapsh_registry[rec_id] = prc_reag_snapsh_rec
        self._prc_reag_snapsh_audit.append(f"PRC:reag:SnapshotPulse:{rec_id}={value:.2f}")
        return prc_reag_snapsh_rec

    def audit_snapshot_pulse_drift(self, prc_reag_snapsh_obs: List[float]) -> Dict[str, Any]:
        """Evaluate SnapshotPulse threshold drift and integrity digest."""
        prc_reag_snapsh_breaches = [x for x in prc_reag_snapsh_obs if x < 3.0 or x > 113.0]
        prc_reag_snapsh_digest_src = f"PRC:reag:SnapshotPulse:{len(prc_reag_snapsh_obs)}:{len(prc_reag_snapsh_breaches)}"
        prc_reag_snapsh_digest = hashlib.sha256(prc_reag_snapsh_digest_src.encode("utf-8")).hexdigest()[:16]
        prc_reag_snapsh_ratio = round(len(prc_reag_snapsh_breaches) / float(len(prc_reag_snapsh_obs)), 4) if prc_reag_snapsh_obs else 0.0
        return {
            "entity": "SnapshotPulse",
            "total": len(prc_reag_snapsh_obs),
            "breaches": len(prc_reag_snapsh_breaches),
            "breach_ratio": prc_reag_snapsh_ratio,
            "digest": prc_reag_snapsh_digest,
        }

    def filter_snapshot_pulse_above_reag(self, min_idle_seconds: float = 10.0) -> List[ProctoringReportAggregatorSnapshotPulseRecord]:
        """Return SnapshotPulse records in report_aggregator where idle_seconds_reag >= threshold."""
        return [r for r in self._prc_reag_snapsh_registry.values() if r.idle_seconds_reag >= min_idle_seconds]

    def export_snapshot_pulse_snapshot_reag(self) -> str:
        """Serialize SnapshotPulse report_aggregator registry state as JSON snapshot."""
        prc_reag_snapsh_rows = [
            {
                "id": r.snapshot_pulse_id,
                "stage": r.proctoring_reag_stage,
                "idle_seconds": r.idle_seconds_reag,
                "score": r.compute_snapshot_pulse_score_reag(),
            }
            for r in self._prc_reag_snapsh_registry.values()
        ]
        return json.dumps({"domain": "proctoring", "module": "report_aggregator", "entity": "SnapshotPulse", "rows": prc_reag_snapsh_rows}, indent=2)

@dataclass
class ProctoringReportAggregatorIntegrityIndexRecord:
    """Analytical Report Aggregator record for IntegrityIndex in Proctoring (PRC)."""
    integrity_index_id: str
    proctoring_reag_stage: str = "CONCLUDED"
    risk_score_reag: float = 18.4
    prc_reag_integr_tags: List[str] = field(default_factory=lambda: ["PRC", "reag", "integrity_index"])
    prc_reag_integr_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_integrity_index_score_reag(self, weight: float = 1.16) -> float:
        """Evaluate reag weighted risk_score score for IntegrityIndex."""
        prc_reag_integr_raw = (self.risk_score_reag * weight) + 4.4
        prc_reag_integr_clamped = max(14.0, min(142.0, prc_reag_integr_raw))
        return round(prc_reag_integr_clamped, 4)

    def validate_integrity_index_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify IntegrityIndex report_aggregator invariants and risk_score bounds [14.0, 142.0]."""
        prc_reag_integr_issues: List[str] = []
        if not self.integrity_index_id:
            prc_reag_integr_issues.append("PRC-reag-04: missing integrity_index_id")
        if self.risk_score_reag < 14.0 or self.risk_score_reag > 142.0:
            prc_reag_integr_issues.append(f"PRC-reag-04: risk_score={self.risk_score_reag} outside [14.0, 142.0]")
        if self.proctoring_reag_stage not in PRC_REPORT_AGGREGATOR_STATES:
            prc_reag_integr_issues.append(f"PRC-reag-04: invalid stage {self.proctoring_reag_stage}")
        return len(prc_reag_integr_issues) == 0, prc_reag_integr_issues


class ProctoringReportAggregatorIntegrityIndexProcessor:
    """Analytical Report Aggregator processor for IntegrityIndex within Proctoring (PRC)."""

    PRC_INTEGRITY_INDEX_LIMIT = 142
    PRC_INTEGRITY_INDEX_FACTOR = 1.16

    def __init__(self):
        self._prc_reag_integr_registry: Dict[str, ProctoringReportAggregatorIntegrityIndexRecord] = {}
        self._prc_reag_integr_audit: List[str] = []

    def upsert_integrity_index_reag(self, rec_id: str, value: float, stage: str = "CONCLUDED") -> ProctoringReportAggregatorIntegrityIndexRecord:
        """Create or update IntegrityIndex record with risk_score in report_aggregator."""
        prc_reag_integr_rec = ProctoringReportAggregatorIntegrityIndexRecord(
            integrity_index_id=rec_id,
            proctoring_reag_stage=stage,
            risk_score_reag=float(value),
        )
        self._prc_reag_integr_registry[rec_id] = prc_reag_integr_rec
        self._prc_reag_integr_audit.append(f"PRC:reag:IntegrityIndex:{rec_id}={value:.2f}")
        return prc_reag_integr_rec

    def entropy_integrity_index_buckets(self, prc_reag_integr_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for IntegrityIndex."""
        if not prc_reag_integr_points:
            return {"entity": "IntegrityIndex", "mode": "entropy_reag", "entropy": 0.0, "bins": bins}
        prc_reag_integr_lo, prc_reag_integr_hi = min(prc_reag_integr_points), max(prc_reag_integr_points)
        prc_reag_integr_span = (prc_reag_integr_hi - prc_reag_integr_lo) or 1.0
        prc_reag_integr_hist = [0] * bins
        for prc_reag_integr_p in prc_reag_integr_points:
            prc_reag_integr_bi = min(bins - 1, int(((prc_reag_integr_p - prc_reag_integr_lo) / prc_reag_integr_span) * bins))
            prc_reag_integr_hist[prc_reag_integr_bi] += 1
        prc_reag_integr_tot = float(len(prc_reag_integr_points))
        prc_reag_integr_ent = -sum((c / prc_reag_integr_tot) * math.log2(c / prc_reag_integr_tot) for c in prc_reag_integr_hist if c > 0)
        return {
            "entity": "IntegrityIndex",
            "bins": prc_reag_integr_hist,
            "entropy": round(prc_reag_integr_ent, 4),
        }

    def filter_integrity_index_above_reag(self, min_risk_score: float = 24.5) -> List[ProctoringReportAggregatorIntegrityIndexRecord]:
        """Return IntegrityIndex records in report_aggregator where risk_score_reag >= threshold."""
        return [r for r in self._prc_reag_integr_registry.values() if r.risk_score_reag >= min_risk_score]

    def export_integrity_index_snapshot_reag(self) -> str:
        """Serialize IntegrityIndex report_aggregator registry state as JSON snapshot."""
        prc_reag_integr_rows = [
            {
                "id": r.integrity_index_id,
                "stage": r.proctoring_reag_stage,
                "risk_score": r.risk_score_reag,
                "score": r.compute_integrity_index_score_reag(),
            }
            for r in self._prc_reag_integr_registry.values()
        ]
        return json.dumps({"domain": "proctoring", "module": "report_aggregator", "entity": "IntegrityIndex", "rows": prc_reag_integr_rows}, indent=2)

@dataclass
class ProctoringReportAggregatorDeviceFingerRecord:
    """Analytical Report Aggregator record for DeviceFinger in Proctoring (PRC)."""
    device_finger_id: str
    proctoring_reag_stage: str = "ARMED"
    blur_count_reag: float = 27.0
    prc_reag_device_tags: List[str] = field(default_factory=lambda: ["PRC", "reag", "device_finger"])
    prc_reag_device_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_device_finger_score_reag(self, weight: float = 1.33) -> float:
        """Evaluate reag weighted blur_count score for DeviceFinger."""
        prc_reag_device_raw = (self.blur_count_reag * weight) + 2.0
        prc_reag_device_clamped = max(25.0, min(171.0, prc_reag_device_raw))
        return round(prc_reag_device_clamped, 4)

    def validate_device_finger_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify DeviceFinger report_aggregator invariants and blur_count bounds [25.0, 171.0]."""
        prc_reag_device_issues: List[str] = []
        if not self.device_finger_id:
            prc_reag_device_issues.append("PRC-reag-05: missing device_finger_id")
        if self.blur_count_reag < 25.0 or self.blur_count_reag > 171.0:
            prc_reag_device_issues.append(f"PRC-reag-05: blur_count={self.blur_count_reag} outside [25.0, 171.0]")
        if self.proctoring_reag_stage not in PRC_REPORT_AGGREGATOR_STATES:
            prc_reag_device_issues.append(f"PRC-reag-05: invalid stage {self.proctoring_reag_stage}")
        return len(prc_reag_device_issues) == 0, prc_reag_device_issues


class ProctoringReportAggregatorDeviceFingerProcessor:
    """Analytical Report Aggregator processor for DeviceFinger within Proctoring (PRC)."""

    PRC_DEVICE_FINGER_LIMIT = 171
    PRC_DEVICE_FINGER_FACTOR = 1.33

    def __init__(self):
        self._prc_reag_device_registry: Dict[str, ProctoringReportAggregatorDeviceFingerRecord] = {}
        self._prc_reag_device_audit: List[str] = []

    def upsert_device_finger_reag(self, rec_id: str, value: float, stage: str = "ARMED") -> ProctoringReportAggregatorDeviceFingerRecord:
        """Create or update DeviceFinger record with blur_count in report_aggregator."""
        prc_reag_device_rec = ProctoringReportAggregatorDeviceFingerRecord(
            device_finger_id=rec_id,
            proctoring_reag_stage=stage,
            blur_count_reag=float(value),
        )
        self._prc_reag_device_registry[rec_id] = prc_reag_device_rec
        self._prc_reag_device_audit.append(f"PRC:reag:DeviceFinger:{rec_id}={value:.2f}")
        return prc_reag_device_rec

    def evaluate_device_finger_cohort(self, prc_reag_device_samples: List[float]) -> Dict[str, Any]:
        """Compute DeviceFinger cohort dispersion and z-score outlier count."""
        if not prc_reag_device_samples:
            return {"entity": "DeviceFinger", "mode": "zscore_reag", "count": 0, "mean": 0.0, "outliers": 0}
        prc_reag_device_scaled = [round((v * self.PRC_DEVICE_FINGER_FACTOR) + 2.0, 4) for v in prc_reag_device_samples]
        prc_reag_device_n = len(prc_reag_device_scaled)
        prc_reag_device_mean = sum(prc_reag_device_scaled) / float(prc_reag_device_n)
        prc_reag_device_var = sum((x - prc_reag_device_mean) ** 2 for x in prc_reag_device_scaled) / float(prc_reag_device_n)
        prc_reag_device_std = math.sqrt(prc_reag_device_var) or 1e-6
        prc_reag_device_outliers = sum(1 for x in prc_reag_device_scaled if abs(x - prc_reag_device_mean) > 2.0 * prc_reag_device_std)
        return {
            "entity": "DeviceFinger",
            "metric": "blur_count",
            "count": prc_reag_device_n,
            "mean": round(prc_reag_device_mean, 4),
            "std_dev": round(prc_reag_device_std, 4),
            "outliers": prc_reag_device_outliers,
        }

    def filter_device_finger_above_reag(self, min_blur_count: float = 39.0) -> List[ProctoringReportAggregatorDeviceFingerRecord]:
        """Return DeviceFinger records in report_aggregator where blur_count_reag >= threshold."""
        return [r for r in self._prc_reag_device_registry.values() if r.blur_count_reag >= min_blur_count]

    def export_device_finger_snapshot_reag(self) -> str:
        """Serialize DeviceFinger report_aggregator registry state as JSON snapshot."""
        prc_reag_device_rows = [
            {
                "id": r.device_finger_id,
                "stage": r.proctoring_reag_stage,
                "blur_count": r.blur_count_reag,
                "score": r.compute_device_finger_score_reag(),
            }
            for r in self._prc_reag_device_registry.values()
        ]
        return json.dumps({"domain": "proctoring", "module": "report_aggregator", "entity": "DeviceFinger", "rows": prc_reag_device_rows}, indent=2)

@dataclass
class ProctoringReportAggregatorAlertEventRecord:
    """Analytical Report Aggregator record for AlertEvent in Proctoring (PRC)."""
    alert_event_id: str
    proctoring_reag_stage: str = "MONITORING"
    integrity_pct_reag: float = 15.3
    prc_reag_alert__tags: List[str] = field(default_factory=lambda: ["PRC", "reag", "alert_event"])
    prc_reag_alert__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_alert_event_score_reag(self, weight: float = 1.5) -> float:
        """Evaluate reag weighted integrity_pct score for AlertEvent."""
        prc_reag_alert__raw = (self.integrity_pct_reag * weight) + 4.3
        prc_reag_alert__clamped = max(11.0, min(50.0, prc_reag_alert__raw))
        return round(prc_reag_alert__clamped, 4)

    def validate_alert_event_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify AlertEvent report_aggregator invariants and integrity_pct bounds [11.0, 50.0]."""
        prc_reag_alert__issues: List[str] = []
        if not self.alert_event_id:
            prc_reag_alert__issues.append("PRC-reag-06: missing alert_event_id")
        if self.integrity_pct_reag < 11.0 or self.integrity_pct_reag > 50.0:
            prc_reag_alert__issues.append(f"PRC-reag-06: integrity_pct={self.integrity_pct_reag} outside [11.0, 50.0]")
        if self.proctoring_reag_stage not in PRC_REPORT_AGGREGATOR_STATES:
            prc_reag_alert__issues.append(f"PRC-reag-06: invalid stage {self.proctoring_reag_stage}")
        return len(prc_reag_alert__issues) == 0, prc_reag_alert__issues


class ProctoringReportAggregatorAlertEventProcessor:
    """Analytical Report Aggregator processor for AlertEvent within Proctoring (PRC)."""

    PRC_ALERT_EVENT_LIMIT = 50
    PRC_ALERT_EVENT_FACTOR = 1.5

    def __init__(self):
        self._prc_reag_alert__registry: Dict[str, ProctoringReportAggregatorAlertEventRecord] = {}
        self._prc_reag_alert__audit: List[str] = []

    def upsert_alert_event_reag(self, rec_id: str, value: float, stage: str = "MONITORING") -> ProctoringReportAggregatorAlertEventRecord:
        """Create or update AlertEvent record with integrity_pct in report_aggregator."""
        prc_reag_alert__rec = ProctoringReportAggregatorAlertEventRecord(
            alert_event_id=rec_id,
            proctoring_reag_stage=stage,
            integrity_pct_reag=float(value),
        )
        self._prc_reag_alert__registry[rec_id] = prc_reag_alert__rec
        self._prc_reag_alert__audit.append(f"PRC:reag:AlertEvent:{rec_id}={value:.2f}")
        return prc_reag_alert__rec

    def smooth_alert_event_series(self, prc_reag_alert__series: List[float], alpha: float = 0.25) -> Dict[str, Any]:
        """Apply exponential smoothing over AlertEvent integrity_pct time series."""
        if not prc_reag_alert__series:
            return {"entity": "AlertEvent", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        prc_reag_alert__ema = prc_reag_alert__series[0] * self.PRC_ALERT_EVENT_FACTOR
        prc_reag_alert__prev = prc_reag_alert__ema
        for prc_reag_alert__pt in prc_reag_alert__series[1:]:
            prc_reag_alert__prev = prc_reag_alert__ema
            prc_reag_alert__adj = (prc_reag_alert__pt * self.PRC_ALERT_EVENT_FACTOR) + 4.3
            prc_reag_alert__ema = (alpha * prc_reag_alert__adj) + ((1.0 - alpha) * prc_reag_alert__ema)
        return {
            "entity": "AlertEvent",
            "metric": "integrity_pct",
            "ema": round(prc_reag_alert__ema, 4),
            "slope": round(prc_reag_alert__ema - prc_reag_alert__prev, 4),
        }

    def filter_alert_event_above_reag(self, min_integrity_pct: float = 28.5) -> List[ProctoringReportAggregatorAlertEventRecord]:
        """Return AlertEvent records in report_aggregator where integrity_pct_reag >= threshold."""
        return [r for r in self._prc_reag_alert__registry.values() if r.integrity_pct_reag >= min_integrity_pct]

    def export_alert_event_snapshot_reag(self) -> str:
        """Serialize AlertEvent report_aggregator registry state as JSON snapshot."""
        prc_reag_alert__rows = [
            {
                "id": r.alert_event_id,
                "stage": r.proctoring_reag_stage,
                "integrity_pct": r.integrity_pct_reag,
                "score": r.compute_alert_event_score_reag(),
            }
            for r in self._prc_reag_alert__registry.values()
        ]
        return json.dumps({"domain": "proctoring", "module": "report_aggregator", "entity": "AlertEvent", "rows": prc_reag_alert__rows}, indent=2)
