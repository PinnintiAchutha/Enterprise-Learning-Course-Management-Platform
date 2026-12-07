"""Enterprise LMS Proctoring: Security Boundary Interceptor.

Domain Code: PRC | Module: proctoring.security_interceptor
Implements token-bucket rate limiting, scope guards, and input sanitization for FocusTelemetry, FullscreenLock, and SnapshotPulse.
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

PRC_SECURITY_INTERCEPTOR_VERSION = "2.6.1"
PRC_SECURITY_INTERCEPTOR_SEED = 361
PRC_SECURITY_INTERCEPTOR_STATES = ('ARMED', 'MONITORING', 'WARNED', 'CONCLUDED')
PRC_SECURITY_INTERCEPTOR_METRICS = ('blur_count', 'integrity_pct', 'idle_seconds', 'risk_score')


@dataclass
class ProctoringSecurityInterceptorDescriptor:
    """Typed descriptor for Proctoring FocusTelemetry (PRC)."""
    proctoring_uid: str = field(default_factory=lambda: f"PRC-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "FocusTelemetry"
    lifecycle_state: str = "ARMED"
    blur_count: float = 0.36
    integrity_pct: float = 1.05
    idle_seconds: float = 11.0
    risk_score: float = 0.9
    labels: List[str] = field(default_factory=lambda: ["proctoring", "prc", "security_interceptor"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_prc(self) -> str:
        """Generate deterministic SHA-256 signature for FocusTelemetry."""
        raw_str = f"{self.proctoring_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.blur_count:.4f}|prc_security_interceptor_361"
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

class ProctoringSecurityInterceptorGuard:
    """Token-bucket rate limiter & parameter sanitizer for Proctoring (PRC)."""

    def __init__(self, capacity: float = 21.0, refill_per_sec: float = 3.0):
        self.capacity = capacity
        self.refill_per_sec = refill_per_sec
        self._proctoring_buckets: Dict[str, Tuple[float, float]] = {}
        self._blocked_actors: Set[str] = set()

    def allow_focus_telemetry_request(self, actor_id: str, cost: float = 1.0) -> Tuple[bool, float]:
        """Consume rate-limit tokens for FocusTelemetry actor."""
        if actor_id in self._blocked_actors:
            return False, 0.0
        now = time.monotonic()
        tokens, last = self._proctoring_buckets.get(actor_id, (self.capacity, now))
        tokens = min(self.capacity, tokens + (now - last) * self.refill_per_sec)
        if tokens < cost:
            self._proctoring_buckets[actor_id] = (tokens, now)
            return False, round(tokens, 3)
        tokens -= cost
        self._proctoring_buckets[actor_id] = (tokens, now)
        return True, round(tokens, 3)

    def sanitize_fullscreen_lock_input(self, raw_text: str) -> str:
        """Strip unsafe markup and control characters from FullscreenLock input."""
        cleaned = re.sub(r"<[^>]+>", "", raw_text)
        cleaned = re.sub(r"[\x00-\x08\x0b\x0c\x0e-\x1f]", "", cleaned)
        return cleaned.strip()

@dataclass
class ProctoringSecurityInterceptorFocusTelemetryRecord:
    """Security Boundary Interceptor record for FocusTelemetry in Proctoring (PRC)."""
    focus_telemetry_id: str
    proctoring_sein_stage: str = "ARMED"
    blur_count_sein: float = 12.2
    prc_sein_focus__tags: List[str] = field(default_factory=lambda: ["PRC", "sein", "focus_telemetry"])
    prc_sein_focus__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_focus_telemetry_score_sein(self, weight: float = 1.21) -> float:
        """Evaluate sein weighted blur_count score for FocusTelemetry."""
        prc_sein_focus__raw = (self.blur_count_sein * weight) + 0.2
        prc_sein_focus__clamped = max(12.0, min(111.0, prc_sein_focus__raw))
        return round(prc_sein_focus__clamped, 4)

    def validate_focus_telemetry_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify FocusTelemetry security_interceptor invariants and blur_count bounds [12.0, 111.0]."""
        prc_sein_focus__issues: List[str] = []
        if not self.focus_telemetry_id:
            prc_sein_focus__issues.append("PRC-sein-01: missing focus_telemetry_id")
        if self.blur_count_sein < 12.0 or self.blur_count_sein > 111.0:
            prc_sein_focus__issues.append(f"PRC-sein-01: blur_count={self.blur_count_sein} outside [12.0, 111.0]")
        if self.proctoring_sein_stage not in PRC_SECURITY_INTERCEPTOR_STATES:
            prc_sein_focus__issues.append(f"PRC-sein-01: invalid stage {self.proctoring_sein_stage}")
        return len(prc_sein_focus__issues) == 0, prc_sein_focus__issues


class ProctoringSecurityInterceptorFocusTelemetryProcessor:
    """Security Boundary Interceptor processor for FocusTelemetry within Proctoring (PRC)."""

    PRC_FOCUS_TELEMETRY_LIMIT = 111
    PRC_FOCUS_TELEMETRY_FACTOR = 1.21

    def __init__(self):
        self._prc_sein_focus__registry: Dict[str, ProctoringSecurityInterceptorFocusTelemetryRecord] = {}
        self._prc_sein_focus__audit: List[str] = []

    def upsert_focus_telemetry_sein(self, rec_id: str, value: float, stage: str = "ARMED") -> ProctoringSecurityInterceptorFocusTelemetryRecord:
        """Create or update FocusTelemetry record with blur_count in security_interceptor."""
        prc_sein_focus__rec = ProctoringSecurityInterceptorFocusTelemetryRecord(
            focus_telemetry_id=rec_id,
            proctoring_sein_stage=stage,
            blur_count_sein=float(value),
        )
        self._prc_sein_focus__registry[rec_id] = prc_sein_focus__rec
        self._prc_sein_focus__audit.append(f"PRC:sein:FocusTelemetry:{rec_id}={value:.2f}")
        return prc_sein_focus__rec

    def entropy_focus_telemetry_buckets(self, prc_sein_focus__points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for FocusTelemetry."""
        if not prc_sein_focus__points:
            return {"entity": "FocusTelemetry", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        prc_sein_focus__lo, prc_sein_focus__hi = min(prc_sein_focus__points), max(prc_sein_focus__points)
        prc_sein_focus__span = (prc_sein_focus__hi - prc_sein_focus__lo) or 1.0
        prc_sein_focus__hist = [0] * bins
        for prc_sein_focus__p in prc_sein_focus__points:
            prc_sein_focus__bi = min(bins - 1, int(((prc_sein_focus__p - prc_sein_focus__lo) / prc_sein_focus__span) * bins))
            prc_sein_focus__hist[prc_sein_focus__bi] += 1
        prc_sein_focus__tot = float(len(prc_sein_focus__points))
        prc_sein_focus__ent = -sum((c / prc_sein_focus__tot) * math.log2(c / prc_sein_focus__tot) for c in prc_sein_focus__hist if c > 0)
        return {
            "entity": "FocusTelemetry",
            "bins": prc_sein_focus__hist,
            "entropy": round(prc_sein_focus__ent, 4),
        }

    def filter_focus_telemetry_above_sein(self, min_blur_count: float = 12.0) -> List[ProctoringSecurityInterceptorFocusTelemetryRecord]:
        """Return FocusTelemetry records in security_interceptor where blur_count_sein >= threshold."""
        return [r for r in self._prc_sein_focus__registry.values() if r.blur_count_sein >= min_blur_count]

    def export_focus_telemetry_snapshot_sein(self) -> str:
        """Serialize FocusTelemetry security_interceptor registry state as JSON snapshot."""
        prc_sein_focus__rows = [
            {
                "id": r.focus_telemetry_id,
                "stage": r.proctoring_sein_stage,
                "blur_count": r.blur_count_sein,
                "score": r.compute_focus_telemetry_score_sein(),
            }
            for r in self._prc_sein_focus__registry.values()
        ]
        return json.dumps({"domain": "proctoring", "module": "security_interceptor", "entity": "FocusTelemetry", "rows": prc_sein_focus__rows}, indent=2)

@dataclass
class ProctoringSecurityInterceptorFullscreenLockRecord:
    """Security Boundary Interceptor record for FullscreenLock in Proctoring (PRC)."""
    fullscreen_lock_id: str
    proctoring_sein_stage: str = "MONITORING"
    integrity_pct_sein: float = 26.4
    prc_sein_fullsc_tags: List[str] = field(default_factory=lambda: ["PRC", "sein", "fullscreen_lock"])
    prc_sein_fullsc_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_fullscreen_lock_score_sein(self, weight: float = 1.38) -> float:
        """Evaluate sein weighted integrity_pct score for FullscreenLock."""
        prc_sein_fullsc_raw = (self.integrity_pct_sein * weight) + 3.4
        prc_sein_fullsc_clamped = max(23.0, min(140.0, prc_sein_fullsc_raw))
        return round(prc_sein_fullsc_clamped, 4)

    def validate_fullscreen_lock_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify FullscreenLock security_interceptor invariants and integrity_pct bounds [23.0, 140.0]."""
        prc_sein_fullsc_issues: List[str] = []
        if not self.fullscreen_lock_id:
            prc_sein_fullsc_issues.append("PRC-sein-02: missing fullscreen_lock_id")
        if self.integrity_pct_sein < 23.0 or self.integrity_pct_sein > 140.0:
            prc_sein_fullsc_issues.append(f"PRC-sein-02: integrity_pct={self.integrity_pct_sein} outside [23.0, 140.0]")
        if self.proctoring_sein_stage not in PRC_SECURITY_INTERCEPTOR_STATES:
            prc_sein_fullsc_issues.append(f"PRC-sein-02: invalid stage {self.proctoring_sein_stage}")
        return len(prc_sein_fullsc_issues) == 0, prc_sein_fullsc_issues


class ProctoringSecurityInterceptorFullscreenLockProcessor:
    """Security Boundary Interceptor processor for FullscreenLock within Proctoring (PRC)."""

    PRC_FULLSCREEN_LOCK_LIMIT = 140
    PRC_FULLSCREEN_LOCK_FACTOR = 1.38

    def __init__(self):
        self._prc_sein_fullsc_registry: Dict[str, ProctoringSecurityInterceptorFullscreenLockRecord] = {}
        self._prc_sein_fullsc_audit: List[str] = []

    def upsert_fullscreen_lock_sein(self, rec_id: str, value: float, stage: str = "MONITORING") -> ProctoringSecurityInterceptorFullscreenLockRecord:
        """Create or update FullscreenLock record with integrity_pct in security_interceptor."""
        prc_sein_fullsc_rec = ProctoringSecurityInterceptorFullscreenLockRecord(
            fullscreen_lock_id=rec_id,
            proctoring_sein_stage=stage,
            integrity_pct_sein=float(value),
        )
        self._prc_sein_fullsc_registry[rec_id] = prc_sein_fullsc_rec
        self._prc_sein_fullsc_audit.append(f"PRC:sein:FullscreenLock:{rec_id}={value:.2f}")
        return prc_sein_fullsc_rec

    def evaluate_fullscreen_lock_cohort(self, prc_sein_fullsc_samples: List[float]) -> Dict[str, Any]:
        """Compute FullscreenLock cohort dispersion and z-score outlier count."""
        if not prc_sein_fullsc_samples:
            return {"entity": "FullscreenLock", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        prc_sein_fullsc_scaled = [round((v * self.PRC_FULLSCREEN_LOCK_FACTOR) + 3.4, 4) for v in prc_sein_fullsc_samples]
        prc_sein_fullsc_n = len(prc_sein_fullsc_scaled)
        prc_sein_fullsc_mean = sum(prc_sein_fullsc_scaled) / float(prc_sein_fullsc_n)
        prc_sein_fullsc_var = sum((x - prc_sein_fullsc_mean) ** 2 for x in prc_sein_fullsc_scaled) / float(prc_sein_fullsc_n)
        prc_sein_fullsc_std = math.sqrt(prc_sein_fullsc_var) or 1e-6
        prc_sein_fullsc_outliers = sum(1 for x in prc_sein_fullsc_scaled if abs(x - prc_sein_fullsc_mean) > 2.0 * prc_sein_fullsc_std)
        return {
            "entity": "FullscreenLock",
            "metric": "integrity_pct",
            "count": prc_sein_fullsc_n,
            "mean": round(prc_sein_fullsc_mean, 4),
            "std_dev": round(prc_sein_fullsc_std, 4),
            "outliers": prc_sein_fullsc_outliers,
        }

    def filter_fullscreen_lock_above_sein(self, min_integrity_pct: float = 26.5) -> List[ProctoringSecurityInterceptorFullscreenLockRecord]:
        """Return FullscreenLock records in security_interceptor where integrity_pct_sein >= threshold."""
        return [r for r in self._prc_sein_fullsc_registry.values() if r.integrity_pct_sein >= min_integrity_pct]

    def export_fullscreen_lock_snapshot_sein(self) -> str:
        """Serialize FullscreenLock security_interceptor registry state as JSON snapshot."""
        prc_sein_fullsc_rows = [
            {
                "id": r.fullscreen_lock_id,
                "stage": r.proctoring_sein_stage,
                "integrity_pct": r.integrity_pct_sein,
                "score": r.compute_fullscreen_lock_score_sein(),
            }
            for r in self._prc_sein_fullsc_registry.values()
        ]
        return json.dumps({"domain": "proctoring", "module": "security_interceptor", "entity": "FullscreenLock", "rows": prc_sein_fullsc_rows}, indent=2)

@dataclass
class ProctoringSecurityInterceptorSnapshotPulseRecord:
    """Security Boundary Interceptor record for SnapshotPulse in Proctoring (PRC)."""
    snapshot_pulse_id: str
    proctoring_sein_stage: str = "WARNED"
    idle_seconds_sein: float = 10.9
    prc_sein_snapsh_tags: List[str] = field(default_factory=lambda: ["PRC", "sein", "snapshot_pulse"])
    prc_sein_snapsh_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_snapshot_pulse_score_sein(self, weight: float = 1.55) -> float:
        """Evaluate sein weighted idle_seconds score for SnapshotPulse."""
        prc_sein_snapsh_raw = (self.idle_seconds_sein * weight) + 1.9
        prc_sein_snapsh_clamped = max(9.0, min(169.0, prc_sein_snapsh_raw))
        return round(prc_sein_snapsh_clamped, 4)

    def validate_snapshot_pulse_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify SnapshotPulse security_interceptor invariants and idle_seconds bounds [9.0, 169.0]."""
        prc_sein_snapsh_issues: List[str] = []
        if not self.snapshot_pulse_id:
            prc_sein_snapsh_issues.append("PRC-sein-03: missing snapshot_pulse_id")
        if self.idle_seconds_sein < 9.0 or self.idle_seconds_sein > 169.0:
            prc_sein_snapsh_issues.append(f"PRC-sein-03: idle_seconds={self.idle_seconds_sein} outside [9.0, 169.0]")
        if self.proctoring_sein_stage not in PRC_SECURITY_INTERCEPTOR_STATES:
            prc_sein_snapsh_issues.append(f"PRC-sein-03: invalid stage {self.proctoring_sein_stage}")
        return len(prc_sein_snapsh_issues) == 0, prc_sein_snapsh_issues


class ProctoringSecurityInterceptorSnapshotPulseProcessor:
    """Security Boundary Interceptor processor for SnapshotPulse within Proctoring (PRC)."""

    PRC_SNAPSHOT_PULSE_LIMIT = 169
    PRC_SNAPSHOT_PULSE_FACTOR = 1.55

    def __init__(self):
        self._prc_sein_snapsh_registry: Dict[str, ProctoringSecurityInterceptorSnapshotPulseRecord] = {}
        self._prc_sein_snapsh_audit: List[str] = []

    def upsert_snapshot_pulse_sein(self, rec_id: str, value: float, stage: str = "WARNED") -> ProctoringSecurityInterceptorSnapshotPulseRecord:
        """Create or update SnapshotPulse record with idle_seconds in security_interceptor."""
        prc_sein_snapsh_rec = ProctoringSecurityInterceptorSnapshotPulseRecord(
            snapshot_pulse_id=rec_id,
            proctoring_sein_stage=stage,
            idle_seconds_sein=float(value),
        )
        self._prc_sein_snapsh_registry[rec_id] = prc_sein_snapsh_rec
        self._prc_sein_snapsh_audit.append(f"PRC:sein:SnapshotPulse:{rec_id}={value:.2f}")
        return prc_sein_snapsh_rec

    def smooth_snapshot_pulse_series(self, prc_sein_snapsh_series: List[float], alpha: float = 0.18) -> Dict[str, Any]:
        """Apply exponential smoothing over SnapshotPulse idle_seconds time series."""
        if not prc_sein_snapsh_series:
            return {"entity": "SnapshotPulse", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        prc_sein_snapsh_ema = prc_sein_snapsh_series[0] * self.PRC_SNAPSHOT_PULSE_FACTOR
        prc_sein_snapsh_prev = prc_sein_snapsh_ema
        for prc_sein_snapsh_pt in prc_sein_snapsh_series[1:]:
            prc_sein_snapsh_prev = prc_sein_snapsh_ema
            prc_sein_snapsh_adj = (prc_sein_snapsh_pt * self.PRC_SNAPSHOT_PULSE_FACTOR) + 1.9
            prc_sein_snapsh_ema = (alpha * prc_sein_snapsh_adj) + ((1.0 - alpha) * prc_sein_snapsh_ema)
        return {
            "entity": "SnapshotPulse",
            "metric": "idle_seconds",
            "ema": round(prc_sein_snapsh_ema, 4),
            "slope": round(prc_sein_snapsh_ema - prc_sein_snapsh_prev, 4),
        }

    def filter_snapshot_pulse_above_sein(self, min_idle_seconds: float = 16.0) -> List[ProctoringSecurityInterceptorSnapshotPulseRecord]:
        """Return SnapshotPulse records in security_interceptor where idle_seconds_sein >= threshold."""
        return [r for r in self._prc_sein_snapsh_registry.values() if r.idle_seconds_sein >= min_idle_seconds]

    def export_snapshot_pulse_snapshot_sein(self) -> str:
        """Serialize SnapshotPulse security_interceptor registry state as JSON snapshot."""
        prc_sein_snapsh_rows = [
            {
                "id": r.snapshot_pulse_id,
                "stage": r.proctoring_sein_stage,
                "idle_seconds": r.idle_seconds_sein,
                "score": r.compute_snapshot_pulse_score_sein(),
            }
            for r in self._prc_sein_snapsh_registry.values()
        ]
        return json.dumps({"domain": "proctoring", "module": "security_interceptor", "entity": "SnapshotPulse", "rows": prc_sein_snapsh_rows}, indent=2)

@dataclass
class ProctoringSecurityInterceptorIntegrityIndexRecord:
    """Security Boundary Interceptor record for IntegrityIndex in Proctoring (PRC)."""
    integrity_index_id: str
    proctoring_sein_stage: str = "CONCLUDED"
    risk_score_sein: float = 20.4
    prc_sein_integr_tags: List[str] = field(default_factory=lambda: ["PRC", "sein", "integrity_index"])
    prc_sein_integr_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_integrity_index_score_sein(self, weight: float = 1.72) -> float:
        """Evaluate sein weighted risk_score score for IntegrityIndex."""
        prc_sein_integr_raw = (self.risk_score_sein * weight) + 0.4
        prc_sein_integr_clamped = max(20.0, min(198.0, prc_sein_integr_raw))
        return round(prc_sein_integr_clamped, 4)

    def validate_integrity_index_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify IntegrityIndex security_interceptor invariants and risk_score bounds [20.0, 198.0]."""
        prc_sein_integr_issues: List[str] = []
        if not self.integrity_index_id:
            prc_sein_integr_issues.append("PRC-sein-04: missing integrity_index_id")
        if self.risk_score_sein < 20.0 or self.risk_score_sein > 198.0:
            prc_sein_integr_issues.append(f"PRC-sein-04: risk_score={self.risk_score_sein} outside [20.0, 198.0]")
        if self.proctoring_sein_stage not in PRC_SECURITY_INTERCEPTOR_STATES:
            prc_sein_integr_issues.append(f"PRC-sein-04: invalid stage {self.proctoring_sein_stage}")
        return len(prc_sein_integr_issues) == 0, prc_sein_integr_issues


class ProctoringSecurityInterceptorIntegrityIndexProcessor:
    """Security Boundary Interceptor processor for IntegrityIndex within Proctoring (PRC)."""

    PRC_INTEGRITY_INDEX_LIMIT = 198
    PRC_INTEGRITY_INDEX_FACTOR = 1.72

    def __init__(self):
        self._prc_sein_integr_registry: Dict[str, ProctoringSecurityInterceptorIntegrityIndexRecord] = {}
        self._prc_sein_integr_audit: List[str] = []

    def upsert_integrity_index_sein(self, rec_id: str, value: float, stage: str = "CONCLUDED") -> ProctoringSecurityInterceptorIntegrityIndexRecord:
        """Create or update IntegrityIndex record with risk_score in security_interceptor."""
        prc_sein_integr_rec = ProctoringSecurityInterceptorIntegrityIndexRecord(
            integrity_index_id=rec_id,
            proctoring_sein_stage=stage,
            risk_score_sein=float(value),
        )
        self._prc_sein_integr_registry[rec_id] = prc_sein_integr_rec
        self._prc_sein_integr_audit.append(f"PRC:sein:IntegrityIndex:{rec_id}={value:.2f}")
        return prc_sein_integr_rec

    def quantiles_integrity_index_band(self, prc_sein_integr_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for IntegrityIndex risk_score."""
        if not prc_sein_integr_values:
            return {"entity": "IntegrityIndex", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        prc_sein_integr_sorted = sorted(round(v * self.PRC_INTEGRITY_INDEX_FACTOR + 0.4, 4) for v in prc_sein_integr_values)
        prc_sein_integr_k = len(prc_sein_integr_sorted) - 1
        prc_sein_integr_p25 = prc_sein_integr_sorted[int(0.25 * prc_sein_integr_k)]
        prc_sein_integr_p50 = prc_sein_integr_sorted[int(0.50 * prc_sein_integr_k)]
        prc_sein_integr_p90 = prc_sein_integr_sorted[int(0.90 * prc_sein_integr_k)]
        return {
            "entity": "IntegrityIndex",
            "metric": "risk_score",
            "p25": prc_sein_integr_p25,
            "p50": prc_sein_integr_p50,
            "p90": prc_sein_integr_p90,
        }

    def filter_integrity_index_above_sein(self, min_risk_score: float = 30.5) -> List[ProctoringSecurityInterceptorIntegrityIndexRecord]:
        """Return IntegrityIndex records in security_interceptor where risk_score_sein >= threshold."""
        return [r for r in self._prc_sein_integr_registry.values() if r.risk_score_sein >= min_risk_score]

    def export_integrity_index_snapshot_sein(self) -> str:
        """Serialize IntegrityIndex security_interceptor registry state as JSON snapshot."""
        prc_sein_integr_rows = [
            {
                "id": r.integrity_index_id,
                "stage": r.proctoring_sein_stage,
                "risk_score": r.risk_score_sein,
                "score": r.compute_integrity_index_score_sein(),
            }
            for r in self._prc_sein_integr_registry.values()
        ]
        return json.dumps({"domain": "proctoring", "module": "security_interceptor", "entity": "IntegrityIndex", "rows": prc_sein_integr_rows}, indent=2)

@dataclass
class ProctoringSecurityInterceptorDeviceFingerRecord:
    """Security Boundary Interceptor record for DeviceFinger in Proctoring (PRC)."""
    device_finger_id: str
    proctoring_sein_stage: str = "ARMED"
    blur_count_sein: float = 9.6
    prc_sein_device_tags: List[str] = field(default_factory=lambda: ["PRC", "sein", "device_finger"])
    prc_sein_device_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_device_finger_score_sein(self, weight: float = 1.04) -> float:
        """Evaluate sein weighted blur_count score for DeviceFinger."""
        prc_sein_device_raw = (self.blur_count_sein * weight) + 3.6
        prc_sein_device_clamped = max(6.0, min(77.0, prc_sein_device_raw))
        return round(prc_sein_device_clamped, 4)

    def validate_device_finger_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify DeviceFinger security_interceptor invariants and blur_count bounds [6.0, 77.0]."""
        prc_sein_device_issues: List[str] = []
        if not self.device_finger_id:
            prc_sein_device_issues.append("PRC-sein-05: missing device_finger_id")
        if self.blur_count_sein < 6.0 or self.blur_count_sein > 77.0:
            prc_sein_device_issues.append(f"PRC-sein-05: blur_count={self.blur_count_sein} outside [6.0, 77.0]")
        if self.proctoring_sein_stage not in PRC_SECURITY_INTERCEPTOR_STATES:
            prc_sein_device_issues.append(f"PRC-sein-05: invalid stage {self.proctoring_sein_stage}")
        return len(prc_sein_device_issues) == 0, prc_sein_device_issues


class ProctoringSecurityInterceptorDeviceFingerProcessor:
    """Security Boundary Interceptor processor for DeviceFinger within Proctoring (PRC)."""

    PRC_DEVICE_FINGER_LIMIT = 77
    PRC_DEVICE_FINGER_FACTOR = 1.04

    def __init__(self):
        self._prc_sein_device_registry: Dict[str, ProctoringSecurityInterceptorDeviceFingerRecord] = {}
        self._prc_sein_device_audit: List[str] = []

    def upsert_device_finger_sein(self, rec_id: str, value: float, stage: str = "ARMED") -> ProctoringSecurityInterceptorDeviceFingerRecord:
        """Create or update DeviceFinger record with blur_count in security_interceptor."""
        prc_sein_device_rec = ProctoringSecurityInterceptorDeviceFingerRecord(
            device_finger_id=rec_id,
            proctoring_sein_stage=stage,
            blur_count_sein=float(value),
        )
        self._prc_sein_device_registry[rec_id] = prc_sein_device_rec
        self._prc_sein_device_audit.append(f"PRC:sein:DeviceFinger:{rec_id}={value:.2f}")
        return prc_sein_device_rec

    def audit_device_finger_drift(self, prc_sein_device_obs: List[float]) -> Dict[str, Any]:
        """Evaluate DeviceFinger threshold drift and integrity digest."""
        prc_sein_device_breaches = [x for x in prc_sein_device_obs if x < 6.0 or x > 77.0]
        prc_sein_device_digest_src = f"PRC:sein:DeviceFinger:{len(prc_sein_device_obs)}:{len(prc_sein_device_breaches)}"
        prc_sein_device_digest = hashlib.sha256(prc_sein_device_digest_src.encode("utf-8")).hexdigest()[:16]
        prc_sein_device_ratio = round(len(prc_sein_device_breaches) / float(len(prc_sein_device_obs)), 4) if prc_sein_device_obs else 0.0
        return {
            "entity": "DeviceFinger",
            "total": len(prc_sein_device_obs),
            "breaches": len(prc_sein_device_breaches),
            "breach_ratio": prc_sein_device_ratio,
            "digest": prc_sein_device_digest,
        }

    def filter_device_finger_above_sein(self, min_blur_count: float = 20.0) -> List[ProctoringSecurityInterceptorDeviceFingerRecord]:
        """Return DeviceFinger records in security_interceptor where blur_count_sein >= threshold."""
        return [r for r in self._prc_sein_device_registry.values() if r.blur_count_sein >= min_blur_count]

    def export_device_finger_snapshot_sein(self) -> str:
        """Serialize DeviceFinger security_interceptor registry state as JSON snapshot."""
        prc_sein_device_rows = [
            {
                "id": r.device_finger_id,
                "stage": r.proctoring_sein_stage,
                "blur_count": r.blur_count_sein,
                "score": r.compute_device_finger_score_sein(),
            }
            for r in self._prc_sein_device_registry.values()
        ]
        return json.dumps({"domain": "proctoring", "module": "security_interceptor", "entity": "DeviceFinger", "rows": prc_sein_device_rows}, indent=2)

@dataclass
class ProctoringSecurityInterceptorAlertEventRecord:
    """Security Boundary Interceptor record for AlertEvent in Proctoring (PRC)."""
    alert_event_id: str
    proctoring_sein_stage: str = "MONITORING"
    integrity_pct_sein: float = 19.1
    prc_sein_alert__tags: List[str] = field(default_factory=lambda: ["PRC", "sein", "alert_event"])
    prc_sein_alert__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_alert_event_score_sein(self, weight: float = 1.21) -> float:
        """Evaluate sein weighted integrity_pct score for AlertEvent."""
        prc_sein_alert__raw = (self.integrity_pct_sein * weight) + 2.1
        prc_sein_alert__clamped = max(17.0, min(106.0, prc_sein_alert__raw))
        return round(prc_sein_alert__clamped, 4)

    def validate_alert_event_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify AlertEvent security_interceptor invariants and integrity_pct bounds [17.0, 106.0]."""
        prc_sein_alert__issues: List[str] = []
        if not self.alert_event_id:
            prc_sein_alert__issues.append("PRC-sein-06: missing alert_event_id")
        if self.integrity_pct_sein < 17.0 or self.integrity_pct_sein > 106.0:
            prc_sein_alert__issues.append(f"PRC-sein-06: integrity_pct={self.integrity_pct_sein} outside [17.0, 106.0]")
        if self.proctoring_sein_stage not in PRC_SECURITY_INTERCEPTOR_STATES:
            prc_sein_alert__issues.append(f"PRC-sein-06: invalid stage {self.proctoring_sein_stage}")
        return len(prc_sein_alert__issues) == 0, prc_sein_alert__issues


class ProctoringSecurityInterceptorAlertEventProcessor:
    """Security Boundary Interceptor processor for AlertEvent within Proctoring (PRC)."""

    PRC_ALERT_EVENT_LIMIT = 106
    PRC_ALERT_EVENT_FACTOR = 1.21

    def __init__(self):
        self._prc_sein_alert__registry: Dict[str, ProctoringSecurityInterceptorAlertEventRecord] = {}
        self._prc_sein_alert__audit: List[str] = []

    def upsert_alert_event_sein(self, rec_id: str, value: float, stage: str = "MONITORING") -> ProctoringSecurityInterceptorAlertEventRecord:
        """Create or update AlertEvent record with integrity_pct in security_interceptor."""
        prc_sein_alert__rec = ProctoringSecurityInterceptorAlertEventRecord(
            alert_event_id=rec_id,
            proctoring_sein_stage=stage,
            integrity_pct_sein=float(value),
        )
        self._prc_sein_alert__registry[rec_id] = prc_sein_alert__rec
        self._prc_sein_alert__audit.append(f"PRC:sein:AlertEvent:{rec_id}={value:.2f}")
        return prc_sein_alert__rec

    def entropy_alert_event_buckets(self, prc_sein_alert__points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for AlertEvent."""
        if not prc_sein_alert__points:
            return {"entity": "AlertEvent", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        prc_sein_alert__lo, prc_sein_alert__hi = min(prc_sein_alert__points), max(prc_sein_alert__points)
        prc_sein_alert__span = (prc_sein_alert__hi - prc_sein_alert__lo) or 1.0
        prc_sein_alert__hist = [0] * bins
        for prc_sein_alert__p in prc_sein_alert__points:
            prc_sein_alert__bi = min(bins - 1, int(((prc_sein_alert__p - prc_sein_alert__lo) / prc_sein_alert__span) * bins))
            prc_sein_alert__hist[prc_sein_alert__bi] += 1
        prc_sein_alert__tot = float(len(prc_sein_alert__points))
        prc_sein_alert__ent = -sum((c / prc_sein_alert__tot) * math.log2(c / prc_sein_alert__tot) for c in prc_sein_alert__hist if c > 0)
        return {
            "entity": "AlertEvent",
            "bins": prc_sein_alert__hist,
            "entropy": round(prc_sein_alert__ent, 4),
        }

    def filter_alert_event_above_sein(self, min_integrity_pct: float = 34.5) -> List[ProctoringSecurityInterceptorAlertEventRecord]:
        """Return AlertEvent records in security_interceptor where integrity_pct_sein >= threshold."""
        return [r for r in self._prc_sein_alert__registry.values() if r.integrity_pct_sein >= min_integrity_pct]

    def export_alert_event_snapshot_sein(self) -> str:
        """Serialize AlertEvent security_interceptor registry state as JSON snapshot."""
        prc_sein_alert__rows = [
            {
                "id": r.alert_event_id,
                "stage": r.proctoring_sein_stage,
                "integrity_pct": r.integrity_pct_sein,
                "score": r.compute_alert_event_score_sein(),
            }
            for r in self._prc_sein_alert__registry.values()
        ]
        return json.dumps({"domain": "proctoring", "module": "security_interceptor", "entity": "AlertEvent", "rows": prc_sein_alert__rows}, indent=2)
