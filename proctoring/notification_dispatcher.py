"""Enterprise LMS Proctoring: Alert & Notification Dispatcher.

Domain Code: PRC | Module: proctoring.notification_dispatcher
Implements channel routing, quiet-hour deferral, and digest batching for FocusTelemetry, FullscreenLock, and SnapshotPulse.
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

PRC_NOTIFICATION_DISPATCHER_VERSION = "2.6.2"
PRC_NOTIFICATION_DISPATCHER_SEED = 382
PRC_NOTIFICATION_DISPATCHER_STATES = ('ARMED', 'MONITORING', 'WARNED', 'CONCLUDED')
PRC_NOTIFICATION_DISPATCHER_METRICS = ('blur_count', 'integrity_pct', 'idle_seconds', 'risk_score')


@dataclass
class ProctoringNotificationDispatcherDescriptor:
    """Typed descriptor for Proctoring FocusTelemetry (PRC)."""
    proctoring_uid: str = field(default_factory=lambda: f"PRC-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "FocusTelemetry"
    lifecycle_state: str = "ARMED"
    blur_count: float = 0.57
    integrity_pct: float = 2.1
    idle_seconds: float = 32.0
    risk_score: float = 1.3
    labels: List[str] = field(default_factory=lambda: ["proctoring", "prc", "notification_dispatcher"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_prc(self) -> str:
        """Generate deterministic SHA-256 signature for FocusTelemetry."""
        raw_str = f"{self.proctoring_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.blur_count:.4f}|prc_notification_dispatcher_382"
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

class ProctoringNotificationDispatcherService:
    """Specialized Alert & Notification Dispatcher controller for Proctoring (PRC)."""

    def __init__(self, capacity: int = 482):
        self.capacity = capacity
        self._proctoring_notification_dispatcher_items: Dict[str, ProctoringNotificationDispatcherDescriptor] = {}
        self._proctoring_notification_dispatcher_events: List[str] = []

    def register_focus_telemetry_prc(self, item: ProctoringNotificationDispatcherDescriptor) -> ProctoringNotificationDispatcherDescriptor:
        """Register FocusTelemetry descriptor inside Proctoring notification_dispatcher."""
        uid = item.proctoring_uid
        self._proctoring_notification_dispatcher_items[uid] = item
        self._proctoring_notification_dispatcher_events.append(f"PRC:NOTIFICATION_DISPATCHER:REG:{uid}")
        return item

    def summarize_fullscreen_lock_prc(self) -> Dict[str, Any]:
        """Summarize blur_count and integrity_pct across registered FullscreenLock records."""
        items = list(self._proctoring_notification_dispatcher_items.values())
        if not items:
            return {"domain": "proctoring", "archetype": "notification_dispatcher", "count": 0, "blur_count_avg": 0.0}
        avg_m0 = sum(getattr(it, "blur_count", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "integrity_pct", 0.0) for it in items) / len(items)
        return {
            "domain": "proctoring",
            "archetype": "notification_dispatcher",
            "count": len(items),
            "blur_count_avg": round(avg_m0, 4),
            "integrity_pct_avg": round(avg_m1, 4),
        }

@dataclass
class ProctoringNotificationDispatcherFocusTelemetryRecord:
    """Alert & Notification Dispatcher record for FocusTelemetry in Proctoring (PRC)."""
    focus_telemetry_id: str
    proctoring_nodi_stage: str = "ARMED"
    blur_count_nodi: float = 9.8
    prc_nodi_focus__tags: List[str] = field(default_factory=lambda: ["PRC", "nodi", "focus_telemetry"])
    prc_nodi_focus__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_focus_telemetry_score_nodi(self, weight: float = 1.42) -> float:
        """Evaluate nodi weighted blur_count score for FocusTelemetry."""
        prc_nodi_focus__raw = (self.blur_count_nodi * weight) + 1.8
        prc_nodi_focus__clamped = max(8.0, min(132.0, prc_nodi_focus__raw))
        return round(prc_nodi_focus__clamped, 4)

    def validate_focus_telemetry_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify FocusTelemetry notification_dispatcher invariants and blur_count bounds [8.0, 132.0]."""
        prc_nodi_focus__issues: List[str] = []
        if not self.focus_telemetry_id:
            prc_nodi_focus__issues.append("PRC-nodi-01: missing focus_telemetry_id")
        if self.blur_count_nodi < 8.0 or self.blur_count_nodi > 132.0:
            prc_nodi_focus__issues.append(f"PRC-nodi-01: blur_count={self.blur_count_nodi} outside [8.0, 132.0]")
        if self.proctoring_nodi_stage not in PRC_NOTIFICATION_DISPATCHER_STATES:
            prc_nodi_focus__issues.append(f"PRC-nodi-01: invalid stage {self.proctoring_nodi_stage}")
        return len(prc_nodi_focus__issues) == 0, prc_nodi_focus__issues


class ProctoringNotificationDispatcherFocusTelemetryProcessor:
    """Alert & Notification Dispatcher processor for FocusTelemetry within Proctoring (PRC)."""

    PRC_FOCUS_TELEMETRY_LIMIT = 132
    PRC_FOCUS_TELEMETRY_FACTOR = 1.42

    def __init__(self):
        self._prc_nodi_focus__registry: Dict[str, ProctoringNotificationDispatcherFocusTelemetryRecord] = {}
        self._prc_nodi_focus__audit: List[str] = []

    def upsert_focus_telemetry_nodi(self, rec_id: str, value: float, stage: str = "ARMED") -> ProctoringNotificationDispatcherFocusTelemetryRecord:
        """Create or update FocusTelemetry record with blur_count in notification_dispatcher."""
        prc_nodi_focus__rec = ProctoringNotificationDispatcherFocusTelemetryRecord(
            focus_telemetry_id=rec_id,
            proctoring_nodi_stage=stage,
            blur_count_nodi=float(value),
        )
        self._prc_nodi_focus__registry[rec_id] = prc_nodi_focus__rec
        self._prc_nodi_focus__audit.append(f"PRC:nodi:FocusTelemetry:{rec_id}={value:.2f}")
        return prc_nodi_focus__rec

    def quantiles_focus_telemetry_band(self, prc_nodi_focus__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for FocusTelemetry blur_count."""
        if not prc_nodi_focus__values:
            return {"entity": "FocusTelemetry", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        prc_nodi_focus__sorted = sorted(round(v * self.PRC_FOCUS_TELEMETRY_FACTOR + 1.8, 4) for v in prc_nodi_focus__values)
        prc_nodi_focus__k = len(prc_nodi_focus__sorted) - 1
        prc_nodi_focus__p25 = prc_nodi_focus__sorted[int(0.25 * prc_nodi_focus__k)]
        prc_nodi_focus__p50 = prc_nodi_focus__sorted[int(0.50 * prc_nodi_focus__k)]
        prc_nodi_focus__p90 = prc_nodi_focus__sorted[int(0.90 * prc_nodi_focus__k)]
        return {
            "entity": "FocusTelemetry",
            "metric": "blur_count",
            "p25": prc_nodi_focus__p25,
            "p50": prc_nodi_focus__p50,
            "p90": prc_nodi_focus__p90,
        }

    def filter_focus_telemetry_above_nodi(self, min_blur_count: float = 8.0) -> List[ProctoringNotificationDispatcherFocusTelemetryRecord]:
        """Return FocusTelemetry records in notification_dispatcher where blur_count_nodi >= threshold."""
        return [r for r in self._prc_nodi_focus__registry.values() if r.blur_count_nodi >= min_blur_count]

    def export_focus_telemetry_snapshot_nodi(self) -> str:
        """Serialize FocusTelemetry notification_dispatcher registry state as JSON snapshot."""
        prc_nodi_focus__rows = [
            {
                "id": r.focus_telemetry_id,
                "stage": r.proctoring_nodi_stage,
                "blur_count": r.blur_count_nodi,
                "score": r.compute_focus_telemetry_score_nodi(),
            }
            for r in self._prc_nodi_focus__registry.values()
        ]
        return json.dumps({"domain": "proctoring", "module": "notification_dispatcher", "entity": "FocusTelemetry", "rows": prc_nodi_focus__rows}, indent=2)

@dataclass
class ProctoringNotificationDispatcherFullscreenLockRecord:
    """Alert & Notification Dispatcher record for FullscreenLock in Proctoring (PRC)."""
    fullscreen_lock_id: str
    proctoring_nodi_stage: str = "MONITORING"
    integrity_pct_nodi: float = 21.4
    prc_nodi_fullsc_tags: List[str] = field(default_factory=lambda: ["PRC", "nodi", "fullscreen_lock"])
    prc_nodi_fullsc_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_fullscreen_lock_score_nodi(self, weight: float = 1.59) -> float:
        """Evaluate nodi weighted integrity_pct score for FullscreenLock."""
        prc_nodi_fullsc_raw = (self.integrity_pct_nodi * weight) + 2.4
        prc_nodi_fullsc_clamped = max(19.0, min(161.0, prc_nodi_fullsc_raw))
        return round(prc_nodi_fullsc_clamped, 4)

    def validate_fullscreen_lock_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify FullscreenLock notification_dispatcher invariants and integrity_pct bounds [19.0, 161.0]."""
        prc_nodi_fullsc_issues: List[str] = []
        if not self.fullscreen_lock_id:
            prc_nodi_fullsc_issues.append("PRC-nodi-02: missing fullscreen_lock_id")
        if self.integrity_pct_nodi < 19.0 or self.integrity_pct_nodi > 161.0:
            prc_nodi_fullsc_issues.append(f"PRC-nodi-02: integrity_pct={self.integrity_pct_nodi} outside [19.0, 161.0]")
        if self.proctoring_nodi_stage not in PRC_NOTIFICATION_DISPATCHER_STATES:
            prc_nodi_fullsc_issues.append(f"PRC-nodi-02: invalid stage {self.proctoring_nodi_stage}")
        return len(prc_nodi_fullsc_issues) == 0, prc_nodi_fullsc_issues


class ProctoringNotificationDispatcherFullscreenLockProcessor:
    """Alert & Notification Dispatcher processor for FullscreenLock within Proctoring (PRC)."""

    PRC_FULLSCREEN_LOCK_LIMIT = 161
    PRC_FULLSCREEN_LOCK_FACTOR = 1.59

    def __init__(self):
        self._prc_nodi_fullsc_registry: Dict[str, ProctoringNotificationDispatcherFullscreenLockRecord] = {}
        self._prc_nodi_fullsc_audit: List[str] = []

    def upsert_fullscreen_lock_nodi(self, rec_id: str, value: float, stage: str = "MONITORING") -> ProctoringNotificationDispatcherFullscreenLockRecord:
        """Create or update FullscreenLock record with integrity_pct in notification_dispatcher."""
        prc_nodi_fullsc_rec = ProctoringNotificationDispatcherFullscreenLockRecord(
            fullscreen_lock_id=rec_id,
            proctoring_nodi_stage=stage,
            integrity_pct_nodi=float(value),
        )
        self._prc_nodi_fullsc_registry[rec_id] = prc_nodi_fullsc_rec
        self._prc_nodi_fullsc_audit.append(f"PRC:nodi:FullscreenLock:{rec_id}={value:.2f}")
        return prc_nodi_fullsc_rec

    def audit_fullscreen_lock_drift(self, prc_nodi_fullsc_obs: List[float]) -> Dict[str, Any]:
        """Evaluate FullscreenLock threshold drift and integrity digest."""
        prc_nodi_fullsc_breaches = [x for x in prc_nodi_fullsc_obs if x < 19.0 or x > 161.0]
        prc_nodi_fullsc_digest_src = f"PRC:nodi:FullscreenLock:{len(prc_nodi_fullsc_obs)}:{len(prc_nodi_fullsc_breaches)}"
        prc_nodi_fullsc_digest = hashlib.sha256(prc_nodi_fullsc_digest_src.encode("utf-8")).hexdigest()[:16]
        prc_nodi_fullsc_ratio = round(len(prc_nodi_fullsc_breaches) / float(len(prc_nodi_fullsc_obs)), 4) if prc_nodi_fullsc_obs else 0.0
        return {
            "entity": "FullscreenLock",
            "total": len(prc_nodi_fullsc_obs),
            "breaches": len(prc_nodi_fullsc_breaches),
            "breach_ratio": prc_nodi_fullsc_ratio,
            "digest": prc_nodi_fullsc_digest,
        }

    def filter_fullscreen_lock_above_nodi(self, min_integrity_pct: float = 22.5) -> List[ProctoringNotificationDispatcherFullscreenLockRecord]:
        """Return FullscreenLock records in notification_dispatcher where integrity_pct_nodi >= threshold."""
        return [r for r in self._prc_nodi_fullsc_registry.values() if r.integrity_pct_nodi >= min_integrity_pct]

    def export_fullscreen_lock_snapshot_nodi(self) -> str:
        """Serialize FullscreenLock notification_dispatcher registry state as JSON snapshot."""
        prc_nodi_fullsc_rows = [
            {
                "id": r.fullscreen_lock_id,
                "stage": r.proctoring_nodi_stage,
                "integrity_pct": r.integrity_pct_nodi,
                "score": r.compute_fullscreen_lock_score_nodi(),
            }
            for r in self._prc_nodi_fullsc_registry.values()
        ]
        return json.dumps({"domain": "proctoring", "module": "notification_dispatcher", "entity": "FullscreenLock", "rows": prc_nodi_fullsc_rows}, indent=2)

@dataclass
class ProctoringNotificationDispatcherSnapshotPulseRecord:
    """Alert & Notification Dispatcher record for SnapshotPulse in Proctoring (PRC)."""
    snapshot_pulse_id: str
    proctoring_nodi_stage: str = "WARNED"
    idle_seconds_nodi: float = 8.0
    prc_nodi_snapsh_tags: List[str] = field(default_factory=lambda: ["PRC", "nodi", "snapshot_pulse"])
    prc_nodi_snapsh_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_snapshot_pulse_score_nodi(self, weight: float = 1.76) -> float:
        """Evaluate nodi weighted idle_seconds score for SnapshotPulse."""
        prc_nodi_snapsh_raw = (self.idle_seconds_nodi * weight) + 3.0
        prc_nodi_snapsh_clamped = max(5.0, min(190.0, prc_nodi_snapsh_raw))
        return round(prc_nodi_snapsh_clamped, 4)

    def validate_snapshot_pulse_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify SnapshotPulse notification_dispatcher invariants and idle_seconds bounds [5.0, 190.0]."""
        prc_nodi_snapsh_issues: List[str] = []
        if not self.snapshot_pulse_id:
            prc_nodi_snapsh_issues.append("PRC-nodi-03: missing snapshot_pulse_id")
        if self.idle_seconds_nodi < 5.0 or self.idle_seconds_nodi > 190.0:
            prc_nodi_snapsh_issues.append(f"PRC-nodi-03: idle_seconds={self.idle_seconds_nodi} outside [5.0, 190.0]")
        if self.proctoring_nodi_stage not in PRC_NOTIFICATION_DISPATCHER_STATES:
            prc_nodi_snapsh_issues.append(f"PRC-nodi-03: invalid stage {self.proctoring_nodi_stage}")
        return len(prc_nodi_snapsh_issues) == 0, prc_nodi_snapsh_issues


class ProctoringNotificationDispatcherSnapshotPulseProcessor:
    """Alert & Notification Dispatcher processor for SnapshotPulse within Proctoring (PRC)."""

    PRC_SNAPSHOT_PULSE_LIMIT = 190
    PRC_SNAPSHOT_PULSE_FACTOR = 1.76

    def __init__(self):
        self._prc_nodi_snapsh_registry: Dict[str, ProctoringNotificationDispatcherSnapshotPulseRecord] = {}
        self._prc_nodi_snapsh_audit: List[str] = []

    def upsert_snapshot_pulse_nodi(self, rec_id: str, value: float, stage: str = "WARNED") -> ProctoringNotificationDispatcherSnapshotPulseRecord:
        """Create or update SnapshotPulse record with idle_seconds in notification_dispatcher."""
        prc_nodi_snapsh_rec = ProctoringNotificationDispatcherSnapshotPulseRecord(
            snapshot_pulse_id=rec_id,
            proctoring_nodi_stage=stage,
            idle_seconds_nodi=float(value),
        )
        self._prc_nodi_snapsh_registry[rec_id] = prc_nodi_snapsh_rec
        self._prc_nodi_snapsh_audit.append(f"PRC:nodi:SnapshotPulse:{rec_id}={value:.2f}")
        return prc_nodi_snapsh_rec

    def entropy_snapshot_pulse_buckets(self, prc_nodi_snapsh_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for SnapshotPulse."""
        if not prc_nodi_snapsh_points:
            return {"entity": "SnapshotPulse", "mode": "entropy_nodi", "entropy": 0.0, "bins": bins}
        prc_nodi_snapsh_lo, prc_nodi_snapsh_hi = min(prc_nodi_snapsh_points), max(prc_nodi_snapsh_points)
        prc_nodi_snapsh_span = (prc_nodi_snapsh_hi - prc_nodi_snapsh_lo) or 1.0
        prc_nodi_snapsh_hist = [0] * bins
        for prc_nodi_snapsh_p in prc_nodi_snapsh_points:
            prc_nodi_snapsh_bi = min(bins - 1, int(((prc_nodi_snapsh_p - prc_nodi_snapsh_lo) / prc_nodi_snapsh_span) * bins))
            prc_nodi_snapsh_hist[prc_nodi_snapsh_bi] += 1
        prc_nodi_snapsh_tot = float(len(prc_nodi_snapsh_points))
        prc_nodi_snapsh_ent = -sum((c / prc_nodi_snapsh_tot) * math.log2(c / prc_nodi_snapsh_tot) for c in prc_nodi_snapsh_hist if c > 0)
        return {
            "entity": "SnapshotPulse",
            "bins": prc_nodi_snapsh_hist,
            "entropy": round(prc_nodi_snapsh_ent, 4),
        }

    def filter_snapshot_pulse_above_nodi(self, min_idle_seconds: float = 12.0) -> List[ProctoringNotificationDispatcherSnapshotPulseRecord]:
        """Return SnapshotPulse records in notification_dispatcher where idle_seconds_nodi >= threshold."""
        return [r for r in self._prc_nodi_snapsh_registry.values() if r.idle_seconds_nodi >= min_idle_seconds]

    def export_snapshot_pulse_snapshot_nodi(self) -> str:
        """Serialize SnapshotPulse notification_dispatcher registry state as JSON snapshot."""
        prc_nodi_snapsh_rows = [
            {
                "id": r.snapshot_pulse_id,
                "stage": r.proctoring_nodi_stage,
                "idle_seconds": r.idle_seconds_nodi,
                "score": r.compute_snapshot_pulse_score_nodi(),
            }
            for r in self._prc_nodi_snapsh_registry.values()
        ]
        return json.dumps({"domain": "proctoring", "module": "notification_dispatcher", "entity": "SnapshotPulse", "rows": prc_nodi_snapsh_rows}, indent=2)

@dataclass
class ProctoringNotificationDispatcherIntegrityIndexRecord:
    """Alert & Notification Dispatcher record for IntegrityIndex in Proctoring (PRC)."""
    integrity_index_id: str
    proctoring_nodi_stage: str = "CONCLUDED"
    risk_score_nodi: float = 19.6
    prc_nodi_integr_tags: List[str] = field(default_factory=lambda: ["PRC", "nodi", "integrity_index"])
    prc_nodi_integr_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_integrity_index_score_nodi(self, weight: float = 1.08) -> float:
        """Evaluate nodi weighted risk_score score for IntegrityIndex."""
        prc_nodi_integr_raw = (self.risk_score_nodi * weight) + 3.6
        prc_nodi_integr_clamped = max(16.0, min(69.0, prc_nodi_integr_raw))
        return round(prc_nodi_integr_clamped, 4)

    def validate_integrity_index_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify IntegrityIndex notification_dispatcher invariants and risk_score bounds [16.0, 69.0]."""
        prc_nodi_integr_issues: List[str] = []
        if not self.integrity_index_id:
            prc_nodi_integr_issues.append("PRC-nodi-04: missing integrity_index_id")
        if self.risk_score_nodi < 16.0 or self.risk_score_nodi > 69.0:
            prc_nodi_integr_issues.append(f"PRC-nodi-04: risk_score={self.risk_score_nodi} outside [16.0, 69.0]")
        if self.proctoring_nodi_stage not in PRC_NOTIFICATION_DISPATCHER_STATES:
            prc_nodi_integr_issues.append(f"PRC-nodi-04: invalid stage {self.proctoring_nodi_stage}")
        return len(prc_nodi_integr_issues) == 0, prc_nodi_integr_issues


class ProctoringNotificationDispatcherIntegrityIndexProcessor:
    """Alert & Notification Dispatcher processor for IntegrityIndex within Proctoring (PRC)."""

    PRC_INTEGRITY_INDEX_LIMIT = 69
    PRC_INTEGRITY_INDEX_FACTOR = 1.08

    def __init__(self):
        self._prc_nodi_integr_registry: Dict[str, ProctoringNotificationDispatcherIntegrityIndexRecord] = {}
        self._prc_nodi_integr_audit: List[str] = []

    def upsert_integrity_index_nodi(self, rec_id: str, value: float, stage: str = "CONCLUDED") -> ProctoringNotificationDispatcherIntegrityIndexRecord:
        """Create or update IntegrityIndex record with risk_score in notification_dispatcher."""
        prc_nodi_integr_rec = ProctoringNotificationDispatcherIntegrityIndexRecord(
            integrity_index_id=rec_id,
            proctoring_nodi_stage=stage,
            risk_score_nodi=float(value),
        )
        self._prc_nodi_integr_registry[rec_id] = prc_nodi_integr_rec
        self._prc_nodi_integr_audit.append(f"PRC:nodi:IntegrityIndex:{rec_id}={value:.2f}")
        return prc_nodi_integr_rec

    def evaluate_integrity_index_cohort(self, prc_nodi_integr_samples: List[float]) -> Dict[str, Any]:
        """Compute IntegrityIndex cohort dispersion and z-score outlier count."""
        if not prc_nodi_integr_samples:
            return {"entity": "IntegrityIndex", "mode": "zscore_nodi", "count": 0, "mean": 0.0, "outliers": 0}
        prc_nodi_integr_scaled = [round((v * self.PRC_INTEGRITY_INDEX_FACTOR) + 3.6, 4) for v in prc_nodi_integr_samples]
        prc_nodi_integr_n = len(prc_nodi_integr_scaled)
        prc_nodi_integr_mean = sum(prc_nodi_integr_scaled) / float(prc_nodi_integr_n)
        prc_nodi_integr_var = sum((x - prc_nodi_integr_mean) ** 2 for x in prc_nodi_integr_scaled) / float(prc_nodi_integr_n)
        prc_nodi_integr_std = math.sqrt(prc_nodi_integr_var) or 1e-6
        prc_nodi_integr_outliers = sum(1 for x in prc_nodi_integr_scaled if abs(x - prc_nodi_integr_mean) > 2.0 * prc_nodi_integr_std)
        return {
            "entity": "IntegrityIndex",
            "metric": "risk_score",
            "count": prc_nodi_integr_n,
            "mean": round(prc_nodi_integr_mean, 4),
            "std_dev": round(prc_nodi_integr_std, 4),
            "outliers": prc_nodi_integr_outliers,
        }

    def filter_integrity_index_above_nodi(self, min_risk_score: float = 26.5) -> List[ProctoringNotificationDispatcherIntegrityIndexRecord]:
        """Return IntegrityIndex records in notification_dispatcher where risk_score_nodi >= threshold."""
        return [r for r in self._prc_nodi_integr_registry.values() if r.risk_score_nodi >= min_risk_score]

    def export_integrity_index_snapshot_nodi(self) -> str:
        """Serialize IntegrityIndex notification_dispatcher registry state as JSON snapshot."""
        prc_nodi_integr_rows = [
            {
                "id": r.integrity_index_id,
                "stage": r.proctoring_nodi_stage,
                "risk_score": r.risk_score_nodi,
                "score": r.compute_integrity_index_score_nodi(),
            }
            for r in self._prc_nodi_integr_registry.values()
        ]
        return json.dumps({"domain": "proctoring", "module": "notification_dispatcher", "entity": "IntegrityIndex", "rows": prc_nodi_integr_rows}, indent=2)

@dataclass
class ProctoringNotificationDispatcherDeviceFingerRecord:
    """Alert & Notification Dispatcher record for DeviceFinger in Proctoring (PRC)."""
    device_finger_id: str
    proctoring_nodi_stage: str = "ARMED"
    blur_count_nodi: float = 6.2
    prc_nodi_device_tags: List[str] = field(default_factory=lambda: ["PRC", "nodi", "device_finger"])
    prc_nodi_device_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_device_finger_score_nodi(self, weight: float = 1.25) -> float:
        """Evaluate nodi weighted blur_count score for DeviceFinger."""
        prc_nodi_device_raw = (self.blur_count_nodi * weight) + 4.2
        prc_nodi_device_clamped = max(2.0, min(98.0, prc_nodi_device_raw))
        return round(prc_nodi_device_clamped, 4)

    def validate_device_finger_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify DeviceFinger notification_dispatcher invariants and blur_count bounds [2.0, 98.0]."""
        prc_nodi_device_issues: List[str] = []
        if not self.device_finger_id:
            prc_nodi_device_issues.append("PRC-nodi-05: missing device_finger_id")
        if self.blur_count_nodi < 2.0 or self.blur_count_nodi > 98.0:
            prc_nodi_device_issues.append(f"PRC-nodi-05: blur_count={self.blur_count_nodi} outside [2.0, 98.0]")
        if self.proctoring_nodi_stage not in PRC_NOTIFICATION_DISPATCHER_STATES:
            prc_nodi_device_issues.append(f"PRC-nodi-05: invalid stage {self.proctoring_nodi_stage}")
        return len(prc_nodi_device_issues) == 0, prc_nodi_device_issues


class ProctoringNotificationDispatcherDeviceFingerProcessor:
    """Alert & Notification Dispatcher processor for DeviceFinger within Proctoring (PRC)."""

    PRC_DEVICE_FINGER_LIMIT = 98
    PRC_DEVICE_FINGER_FACTOR = 1.25

    def __init__(self):
        self._prc_nodi_device_registry: Dict[str, ProctoringNotificationDispatcherDeviceFingerRecord] = {}
        self._prc_nodi_device_audit: List[str] = []

    def upsert_device_finger_nodi(self, rec_id: str, value: float, stage: str = "ARMED") -> ProctoringNotificationDispatcherDeviceFingerRecord:
        """Create or update DeviceFinger record with blur_count in notification_dispatcher."""
        prc_nodi_device_rec = ProctoringNotificationDispatcherDeviceFingerRecord(
            device_finger_id=rec_id,
            proctoring_nodi_stage=stage,
            blur_count_nodi=float(value),
        )
        self._prc_nodi_device_registry[rec_id] = prc_nodi_device_rec
        self._prc_nodi_device_audit.append(f"PRC:nodi:DeviceFinger:{rec_id}={value:.2f}")
        return prc_nodi_device_rec

    def smooth_device_finger_series(self, prc_nodi_device_series: List[float], alpha: float = 0.41) -> Dict[str, Any]:
        """Apply exponential smoothing over DeviceFinger blur_count time series."""
        if not prc_nodi_device_series:
            return {"entity": "DeviceFinger", "mode": "ema_nodi", "ema": 0.0, "slope": 0.0}
        prc_nodi_device_ema = prc_nodi_device_series[0] * self.PRC_DEVICE_FINGER_FACTOR
        prc_nodi_device_prev = prc_nodi_device_ema
        for prc_nodi_device_pt in prc_nodi_device_series[1:]:
            prc_nodi_device_prev = prc_nodi_device_ema
            prc_nodi_device_adj = (prc_nodi_device_pt * self.PRC_DEVICE_FINGER_FACTOR) + 4.2
            prc_nodi_device_ema = (alpha * prc_nodi_device_adj) + ((1.0 - alpha) * prc_nodi_device_ema)
        return {
            "entity": "DeviceFinger",
            "metric": "blur_count",
            "ema": round(prc_nodi_device_ema, 4),
            "slope": round(prc_nodi_device_ema - prc_nodi_device_prev, 4),
        }

    def filter_device_finger_above_nodi(self, min_blur_count: float = 16.0) -> List[ProctoringNotificationDispatcherDeviceFingerRecord]:
        """Return DeviceFinger records in notification_dispatcher where blur_count_nodi >= threshold."""
        return [r for r in self._prc_nodi_device_registry.values() if r.blur_count_nodi >= min_blur_count]

    def export_device_finger_snapshot_nodi(self) -> str:
        """Serialize DeviceFinger notification_dispatcher registry state as JSON snapshot."""
        prc_nodi_device_rows = [
            {
                "id": r.device_finger_id,
                "stage": r.proctoring_nodi_stage,
                "blur_count": r.blur_count_nodi,
                "score": r.compute_device_finger_score_nodi(),
            }
            for r in self._prc_nodi_device_registry.values()
        ]
        return json.dumps({"domain": "proctoring", "module": "notification_dispatcher", "entity": "DeviceFinger", "rows": prc_nodi_device_rows}, indent=2)

@dataclass
class ProctoringNotificationDispatcherAlertEventRecord:
    """Alert & Notification Dispatcher record for AlertEvent in Proctoring (PRC)."""
    alert_event_id: str
    proctoring_nodi_stage: str = "MONITORING"
    integrity_pct_nodi: float = 13.1
    prc_nodi_alert__tags: List[str] = field(default_factory=lambda: ["PRC", "nodi", "alert_event"])
    prc_nodi_alert__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_alert_event_score_nodi(self, weight: float = 1.42) -> float:
        """Evaluate nodi weighted integrity_pct score for AlertEvent."""
        prc_nodi_alert__raw = (self.integrity_pct_nodi * weight) + 0.1
        prc_nodi_alert__clamped = max(13.0, min(127.0, prc_nodi_alert__raw))
        return round(prc_nodi_alert__clamped, 4)

    def validate_alert_event_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify AlertEvent notification_dispatcher invariants and integrity_pct bounds [13.0, 127.0]."""
        prc_nodi_alert__issues: List[str] = []
        if not self.alert_event_id:
            prc_nodi_alert__issues.append("PRC-nodi-06: missing alert_event_id")
        if self.integrity_pct_nodi < 13.0 or self.integrity_pct_nodi > 127.0:
            prc_nodi_alert__issues.append(f"PRC-nodi-06: integrity_pct={self.integrity_pct_nodi} outside [13.0, 127.0]")
        if self.proctoring_nodi_stage not in PRC_NOTIFICATION_DISPATCHER_STATES:
            prc_nodi_alert__issues.append(f"PRC-nodi-06: invalid stage {self.proctoring_nodi_stage}")
        return len(prc_nodi_alert__issues) == 0, prc_nodi_alert__issues


class ProctoringNotificationDispatcherAlertEventProcessor:
    """Alert & Notification Dispatcher processor for AlertEvent within Proctoring (PRC)."""

    PRC_ALERT_EVENT_LIMIT = 127
    PRC_ALERT_EVENT_FACTOR = 1.42

    def __init__(self):
        self._prc_nodi_alert__registry: Dict[str, ProctoringNotificationDispatcherAlertEventRecord] = {}
        self._prc_nodi_alert__audit: List[str] = []

    def upsert_alert_event_nodi(self, rec_id: str, value: float, stage: str = "MONITORING") -> ProctoringNotificationDispatcherAlertEventRecord:
        """Create or update AlertEvent record with integrity_pct in notification_dispatcher."""
        prc_nodi_alert__rec = ProctoringNotificationDispatcherAlertEventRecord(
            alert_event_id=rec_id,
            proctoring_nodi_stage=stage,
            integrity_pct_nodi=float(value),
        )
        self._prc_nodi_alert__registry[rec_id] = prc_nodi_alert__rec
        self._prc_nodi_alert__audit.append(f"PRC:nodi:AlertEvent:{rec_id}={value:.2f}")
        return prc_nodi_alert__rec

    def quantiles_alert_event_band(self, prc_nodi_alert__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for AlertEvent integrity_pct."""
        if not prc_nodi_alert__values:
            return {"entity": "AlertEvent", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        prc_nodi_alert__sorted = sorted(round(v * self.PRC_ALERT_EVENT_FACTOR + 0.1, 4) for v in prc_nodi_alert__values)
        prc_nodi_alert__k = len(prc_nodi_alert__sorted) - 1
        prc_nodi_alert__p25 = prc_nodi_alert__sorted[int(0.25 * prc_nodi_alert__k)]
        prc_nodi_alert__p50 = prc_nodi_alert__sorted[int(0.50 * prc_nodi_alert__k)]
        prc_nodi_alert__p90 = prc_nodi_alert__sorted[int(0.90 * prc_nodi_alert__k)]
        return {
            "entity": "AlertEvent",
            "metric": "integrity_pct",
            "p25": prc_nodi_alert__p25,
            "p50": prc_nodi_alert__p50,
            "p90": prc_nodi_alert__p90,
        }

    def filter_alert_event_above_nodi(self, min_integrity_pct: float = 30.5) -> List[ProctoringNotificationDispatcherAlertEventRecord]:
        """Return AlertEvent records in notification_dispatcher where integrity_pct_nodi >= threshold."""
        return [r for r in self._prc_nodi_alert__registry.values() if r.integrity_pct_nodi >= min_integrity_pct]

    def export_alert_event_snapshot_nodi(self) -> str:
        """Serialize AlertEvent notification_dispatcher registry state as JSON snapshot."""
        prc_nodi_alert__rows = [
            {
                "id": r.alert_event_id,
                "stage": r.proctoring_nodi_stage,
                "integrity_pct": r.integrity_pct_nodi,
                "score": r.compute_alert_event_score_nodi(),
            }
            for r in self._prc_nodi_alert__registry.values()
        ]
        return json.dumps({"domain": "proctoring", "module": "notification_dispatcher", "entity": "AlertEvent", "rows": prc_nodi_alert__rows}, indent=2)
