"""Enterprise LMS Audit: Security Boundary Interceptor.

Domain Code: AUD | Module: audit.security_interceptor
Implements token-bucket rate limiting, scope guards, and input sanitization for ForensicEntry, HashChainLink, and AccessSnapshot.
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

AUD_SECURITY_INTERCEPTOR_VERSION = "2.6.5"
AUD_SECURITY_INTERCEPTOR_SEED = 225
AUD_SECURITY_INTERCEPTOR_STATES = ('RECORDED', 'HASHED', 'VERIFIED', 'SEALED')
AUD_SECURITY_INTERCEPTOR_METRICS = ('chain_depth', 'verify_latency', 'anomaly_weight', 'event_volume')


@dataclass
class AuditSecurityInterceptorDescriptor:
    """Typed descriptor for Audit ForensicEntry (AUD)."""
    audit_uid: str = field(default_factory=lambda: f"AUD-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ForensicEntry"
    lifecycle_state: str = "RECORDED"
    chain_depth: float = 0.5
    verify_latency: float = 1.75
    anomaly_weight: float = 55.0
    event_volume: float = 0.9
    labels: List[str] = field(default_factory=lambda: ["audit", "aud", "security_interceptor"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_aud(self) -> str:
        """Generate deterministic SHA-256 signature for ForensicEntry."""
        raw_str = f"{self.audit_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.chain_depth:.4f}|aud_security_interceptor_225"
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

class AuditSecurityInterceptorGuard:
    """Token-bucket rate limiter & parameter sanitizer for Audit (AUD)."""

    def __init__(self, capacity: float = 45.0, refill_per_sec: float = 2.0):
        self.capacity = capacity
        self.refill_per_sec = refill_per_sec
        self._audit_buckets: Dict[str, Tuple[float, float]] = {}
        self._blocked_actors: Set[str] = set()

    def allow_forensic_entry_request(self, actor_id: str, cost: float = 1.0) -> Tuple[bool, float]:
        """Consume rate-limit tokens for ForensicEntry actor."""
        if actor_id in self._blocked_actors:
            return False, 0.0
        now = time.monotonic()
        tokens, last = self._audit_buckets.get(actor_id, (self.capacity, now))
        tokens = min(self.capacity, tokens + (now - last) * self.refill_per_sec)
        if tokens < cost:
            self._audit_buckets[actor_id] = (tokens, now)
            return False, round(tokens, 3)
        tokens -= cost
        self._audit_buckets[actor_id] = (tokens, now)
        return True, round(tokens, 3)

    def sanitize_hash_chain_link_input(self, raw_text: str) -> str:
        """Strip unsafe markup and control characters from HashChainLink input."""
        cleaned = re.sub(r"<[^>]+>", "", raw_text)
        cleaned = re.sub(r"[\x00-\x08\x0b\x0c\x0e-\x1f]", "", cleaned)
        return cleaned.strip()

@dataclass
class AuditSecurityInterceptorForensicEntryRecord:
    """Security Boundary Interceptor record for ForensicEntry in Audit (AUD)."""
    forensic_entry_id: str
    audit_sein_stage: str = "RECORDED"
    chain_depth_sein: float = 2.7
    aud_sein_forens_tags: List[str] = field(default_factory=lambda: ["AUD", "sein", "forensic_entry"])
    aud_sein_forens_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_forensic_entry_score_sein(self, weight: float = 1.55) -> float:
        """Evaluate sein weighted chain_depth score for ForensicEntry."""
        aud_sein_forens_raw = (self.chain_depth_sein * weight) + 1.7
        aud_sein_forens_clamped = max(1.0, min(125.0, aud_sein_forens_raw))
        return round(aud_sein_forens_clamped, 4)

    def validate_forensic_entry_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ForensicEntry security_interceptor invariants and chain_depth bounds [1.0, 125.0]."""
        aud_sein_forens_issues: List[str] = []
        if not self.forensic_entry_id:
            aud_sein_forens_issues.append("AUD-sein-01: missing forensic_entry_id")
        if self.chain_depth_sein < 1.0 or self.chain_depth_sein > 125.0:
            aud_sein_forens_issues.append(f"AUD-sein-01: chain_depth={self.chain_depth_sein} outside [1.0, 125.0]")
        if self.audit_sein_stage not in AUD_SECURITY_INTERCEPTOR_STATES:
            aud_sein_forens_issues.append(f"AUD-sein-01: invalid stage {self.audit_sein_stage}")
        return len(aud_sein_forens_issues) == 0, aud_sein_forens_issues


class AuditSecurityInterceptorForensicEntryProcessor:
    """Security Boundary Interceptor processor for ForensicEntry within Audit (AUD)."""

    AUD_FORENSIC_ENTRY_LIMIT = 125
    AUD_FORENSIC_ENTRY_FACTOR = 1.55

    def __init__(self):
        self._aud_sein_forens_registry: Dict[str, AuditSecurityInterceptorForensicEntryRecord] = {}
        self._aud_sein_forens_audit: List[str] = []

    def upsert_forensic_entry_sein(self, rec_id: str, value: float, stage: str = "RECORDED") -> AuditSecurityInterceptorForensicEntryRecord:
        """Create or update ForensicEntry record with chain_depth in security_interceptor."""
        aud_sein_forens_rec = AuditSecurityInterceptorForensicEntryRecord(
            forensic_entry_id=rec_id,
            audit_sein_stage=stage,
            chain_depth_sein=float(value),
        )
        self._aud_sein_forens_registry[rec_id] = aud_sein_forens_rec
        self._aud_sein_forens_audit.append(f"AUD:sein:ForensicEntry:{rec_id}={value:.2f}")
        return aud_sein_forens_rec

    def entropy_forensic_entry_buckets(self, aud_sein_forens_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for ForensicEntry."""
        if not aud_sein_forens_points:
            return {"entity": "ForensicEntry", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        aud_sein_forens_lo, aud_sein_forens_hi = min(aud_sein_forens_points), max(aud_sein_forens_points)
        aud_sein_forens_span = (aud_sein_forens_hi - aud_sein_forens_lo) or 1.0
        aud_sein_forens_hist = [0] * bins
        for aud_sein_forens_p in aud_sein_forens_points:
            aud_sein_forens_bi = min(bins - 1, int(((aud_sein_forens_p - aud_sein_forens_lo) / aud_sein_forens_span) * bins))
            aud_sein_forens_hist[aud_sein_forens_bi] += 1
        aud_sein_forens_tot = float(len(aud_sein_forens_points))
        aud_sein_forens_ent = -sum((c / aud_sein_forens_tot) * math.log2(c / aud_sein_forens_tot) for c in aud_sein_forens_hist if c > 0)
        return {
            "entity": "ForensicEntry",
            "bins": aud_sein_forens_hist,
            "entropy": round(aud_sein_forens_ent, 4),
        }

    def filter_forensic_entry_above_sein(self, min_chain_depth: float = 1.0) -> List[AuditSecurityInterceptorForensicEntryRecord]:
        """Return ForensicEntry records in security_interceptor where chain_depth_sein >= threshold."""
        return [r for r in self._aud_sein_forens_registry.values() if r.chain_depth_sein >= min_chain_depth]

    def export_forensic_entry_snapshot_sein(self) -> str:
        """Serialize ForensicEntry security_interceptor registry state as JSON snapshot."""
        aud_sein_forens_rows = [
            {
                "id": r.forensic_entry_id,
                "stage": r.audit_sein_stage,
                "chain_depth": r.chain_depth_sein,
                "score": r.compute_forensic_entry_score_sein(),
            }
            for r in self._aud_sein_forens_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "security_interceptor", "entity": "ForensicEntry", "rows": aud_sein_forens_rows}, indent=2)

@dataclass
class AuditSecurityInterceptorHashChainLinkRecord:
    """Security Boundary Interceptor record for HashChainLink in Audit (AUD)."""
    hash_chain_link_id: str
    audit_sein_stage: str = "HASHED"
    verify_latency_sein: float = 12.7
    aud_sein_hash_c_tags: List[str] = field(default_factory=lambda: ["AUD", "sein", "hash_chain_link"])
    aud_sein_hash_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_hash_chain_link_score_sein(self, weight: float = 1.72) -> float:
        """Evaluate sein weighted verify_latency score for HashChainLink."""
        aud_sein_hash_c_raw = (self.verify_latency_sein * weight) + 0.7
        aud_sein_hash_c_clamped = max(12.0, min(154.0, aud_sein_hash_c_raw))
        return round(aud_sein_hash_c_clamped, 4)

    def validate_hash_chain_link_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify HashChainLink security_interceptor invariants and verify_latency bounds [12.0, 154.0]."""
        aud_sein_hash_c_issues: List[str] = []
        if not self.hash_chain_link_id:
            aud_sein_hash_c_issues.append("AUD-sein-02: missing hash_chain_link_id")
        if self.verify_latency_sein < 12.0 or self.verify_latency_sein > 154.0:
            aud_sein_hash_c_issues.append(f"AUD-sein-02: verify_latency={self.verify_latency_sein} outside [12.0, 154.0]")
        if self.audit_sein_stage not in AUD_SECURITY_INTERCEPTOR_STATES:
            aud_sein_hash_c_issues.append(f"AUD-sein-02: invalid stage {self.audit_sein_stage}")
        return len(aud_sein_hash_c_issues) == 0, aud_sein_hash_c_issues


class AuditSecurityInterceptorHashChainLinkProcessor:
    """Security Boundary Interceptor processor for HashChainLink within Audit (AUD)."""

    AUD_HASH_CHAIN_LINK_LIMIT = 154
    AUD_HASH_CHAIN_LINK_FACTOR = 1.72

    def __init__(self):
        self._aud_sein_hash_c_registry: Dict[str, AuditSecurityInterceptorHashChainLinkRecord] = {}
        self._aud_sein_hash_c_audit: List[str] = []

    def upsert_hash_chain_link_sein(self, rec_id: str, value: float, stage: str = "HASHED") -> AuditSecurityInterceptorHashChainLinkRecord:
        """Create or update HashChainLink record with verify_latency in security_interceptor."""
        aud_sein_hash_c_rec = AuditSecurityInterceptorHashChainLinkRecord(
            hash_chain_link_id=rec_id,
            audit_sein_stage=stage,
            verify_latency_sein=float(value),
        )
        self._aud_sein_hash_c_registry[rec_id] = aud_sein_hash_c_rec
        self._aud_sein_hash_c_audit.append(f"AUD:sein:HashChainLink:{rec_id}={value:.2f}")
        return aud_sein_hash_c_rec

    def evaluate_hash_chain_link_cohort(self, aud_sein_hash_c_samples: List[float]) -> Dict[str, Any]:
        """Compute HashChainLink cohort dispersion and z-score outlier count."""
        if not aud_sein_hash_c_samples:
            return {"entity": "HashChainLink", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        aud_sein_hash_c_scaled = [round((v * self.AUD_HASH_CHAIN_LINK_FACTOR) + 0.7, 4) for v in aud_sein_hash_c_samples]
        aud_sein_hash_c_n = len(aud_sein_hash_c_scaled)
        aud_sein_hash_c_mean = sum(aud_sein_hash_c_scaled) / float(aud_sein_hash_c_n)
        aud_sein_hash_c_var = sum((x - aud_sein_hash_c_mean) ** 2 for x in aud_sein_hash_c_scaled) / float(aud_sein_hash_c_n)
        aud_sein_hash_c_std = math.sqrt(aud_sein_hash_c_var) or 1e-6
        aud_sein_hash_c_outliers = sum(1 for x in aud_sein_hash_c_scaled if abs(x - aud_sein_hash_c_mean) > 2.0 * aud_sein_hash_c_std)
        return {
            "entity": "HashChainLink",
            "metric": "verify_latency",
            "count": aud_sein_hash_c_n,
            "mean": round(aud_sein_hash_c_mean, 4),
            "std_dev": round(aud_sein_hash_c_std, 4),
            "outliers": aud_sein_hash_c_outliers,
        }

    def filter_hash_chain_link_above_sein(self, min_verify_latency: float = 15.5) -> List[AuditSecurityInterceptorHashChainLinkRecord]:
        """Return HashChainLink records in security_interceptor where verify_latency_sein >= threshold."""
        return [r for r in self._aud_sein_hash_c_registry.values() if r.verify_latency_sein >= min_verify_latency]

    def export_hash_chain_link_snapshot_sein(self) -> str:
        """Serialize HashChainLink security_interceptor registry state as JSON snapshot."""
        aud_sein_hash_c_rows = [
            {
                "id": r.hash_chain_link_id,
                "stage": r.audit_sein_stage,
                "verify_latency": r.verify_latency_sein,
                "score": r.compute_hash_chain_link_score_sein(),
            }
            for r in self._aud_sein_hash_c_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "security_interceptor", "entity": "HashChainLink", "rows": aud_sein_hash_c_rows}, indent=2)

@dataclass
class AuditSecurityInterceptorAccessSnapshotRecord:
    """Security Boundary Interceptor record for AccessSnapshot in Audit (AUD)."""
    access_snapshot_id: str
    audit_sein_stage: str = "VERIFIED"
    anomaly_weight_sein: float = 27.4
    aud_sein_access_tags: List[str] = field(default_factory=lambda: ["AUD", "sein", "access_snapshot"])
    aud_sein_access_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_access_snapshot_score_sein(self, weight: float = 1.04) -> float:
        """Evaluate sein weighted anomaly_weight score for AccessSnapshot."""
        aud_sein_access_raw = (self.anomaly_weight_sein * weight) + 4.4
        aud_sein_access_clamped = max(23.0, min(183.0, aud_sein_access_raw))
        return round(aud_sein_access_clamped, 4)

    def validate_access_snapshot_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify AccessSnapshot security_interceptor invariants and anomaly_weight bounds [23.0, 183.0]."""
        aud_sein_access_issues: List[str] = []
        if not self.access_snapshot_id:
            aud_sein_access_issues.append("AUD-sein-03: missing access_snapshot_id")
        if self.anomaly_weight_sein < 23.0 or self.anomaly_weight_sein > 183.0:
            aud_sein_access_issues.append(f"AUD-sein-03: anomaly_weight={self.anomaly_weight_sein} outside [23.0, 183.0]")
        if self.audit_sein_stage not in AUD_SECURITY_INTERCEPTOR_STATES:
            aud_sein_access_issues.append(f"AUD-sein-03: invalid stage {self.audit_sein_stage}")
        return len(aud_sein_access_issues) == 0, aud_sein_access_issues


class AuditSecurityInterceptorAccessSnapshotProcessor:
    """Security Boundary Interceptor processor for AccessSnapshot within Audit (AUD)."""

    AUD_ACCESS_SNAPSHOT_LIMIT = 183
    AUD_ACCESS_SNAPSHOT_FACTOR = 1.04

    def __init__(self):
        self._aud_sein_access_registry: Dict[str, AuditSecurityInterceptorAccessSnapshotRecord] = {}
        self._aud_sein_access_audit: List[str] = []

    def upsert_access_snapshot_sein(self, rec_id: str, value: float, stage: str = "VERIFIED") -> AuditSecurityInterceptorAccessSnapshotRecord:
        """Create or update AccessSnapshot record with anomaly_weight in security_interceptor."""
        aud_sein_access_rec = AuditSecurityInterceptorAccessSnapshotRecord(
            access_snapshot_id=rec_id,
            audit_sein_stage=stage,
            anomaly_weight_sein=float(value),
        )
        self._aud_sein_access_registry[rec_id] = aud_sein_access_rec
        self._aud_sein_access_audit.append(f"AUD:sein:AccessSnapshot:{rec_id}={value:.2f}")
        return aud_sein_access_rec

    def smooth_access_snapshot_series(self, aud_sein_access_series: List[float], alpha: float = 0.62) -> Dict[str, Any]:
        """Apply exponential smoothing over AccessSnapshot anomaly_weight time series."""
        if not aud_sein_access_series:
            return {"entity": "AccessSnapshot", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        aud_sein_access_ema = aud_sein_access_series[0] * self.AUD_ACCESS_SNAPSHOT_FACTOR
        aud_sein_access_prev = aud_sein_access_ema
        for aud_sein_access_pt in aud_sein_access_series[1:]:
            aud_sein_access_prev = aud_sein_access_ema
            aud_sein_access_adj = (aud_sein_access_pt * self.AUD_ACCESS_SNAPSHOT_FACTOR) + 4.4
            aud_sein_access_ema = (alpha * aud_sein_access_adj) + ((1.0 - alpha) * aud_sein_access_ema)
        return {
            "entity": "AccessSnapshot",
            "metric": "anomaly_weight",
            "ema": round(aud_sein_access_ema, 4),
            "slope": round(aud_sein_access_ema - aud_sein_access_prev, 4),
        }

    def filter_access_snapshot_above_sein(self, min_anomaly_weight: float = 30.0) -> List[AuditSecurityInterceptorAccessSnapshotRecord]:
        """Return AccessSnapshot records in security_interceptor where anomaly_weight_sein >= threshold."""
        return [r for r in self._aud_sein_access_registry.values() if r.anomaly_weight_sein >= min_anomaly_weight]

    def export_access_snapshot_snapshot_sein(self) -> str:
        """Serialize AccessSnapshot security_interceptor registry state as JSON snapshot."""
        aud_sein_access_rows = [
            {
                "id": r.access_snapshot_id,
                "stage": r.audit_sein_stage,
                "anomaly_weight": r.anomaly_weight_sein,
                "score": r.compute_access_snapshot_score_sein(),
            }
            for r in self._aud_sein_access_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "security_interceptor", "entity": "AccessSnapshot", "rows": aud_sein_access_rows}, indent=2)

@dataclass
class AuditSecurityInterceptorRetentionRuleRecord:
    """Security Boundary Interceptor record for RetentionRule in Audit (AUD)."""
    retention_rule_id: str
    audit_sein_stage: str = "SEALED"
    event_volume_sein: float = 12.4
    aud_sein_retent_tags: List[str] = field(default_factory=lambda: ["AUD", "sein", "retention_rule"])
    aud_sein_retent_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_retention_rule_score_sein(self, weight: float = 1.21) -> float:
        """Evaluate sein weighted event_volume score for RetentionRule."""
        aud_sein_retent_raw = (self.event_volume_sein * weight) + 3.4
        aud_sein_retent_clamped = max(9.0, min(62.0, aud_sein_retent_raw))
        return round(aud_sein_retent_clamped, 4)

    def validate_retention_rule_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify RetentionRule security_interceptor invariants and event_volume bounds [9.0, 62.0]."""
        aud_sein_retent_issues: List[str] = []
        if not self.retention_rule_id:
            aud_sein_retent_issues.append("AUD-sein-04: missing retention_rule_id")
        if self.event_volume_sein < 9.0 or self.event_volume_sein > 62.0:
            aud_sein_retent_issues.append(f"AUD-sein-04: event_volume={self.event_volume_sein} outside [9.0, 62.0]")
        if self.audit_sein_stage not in AUD_SECURITY_INTERCEPTOR_STATES:
            aud_sein_retent_issues.append(f"AUD-sein-04: invalid stage {self.audit_sein_stage}")
        return len(aud_sein_retent_issues) == 0, aud_sein_retent_issues


class AuditSecurityInterceptorRetentionRuleProcessor:
    """Security Boundary Interceptor processor for RetentionRule within Audit (AUD)."""

    AUD_RETENTION_RULE_LIMIT = 62
    AUD_RETENTION_RULE_FACTOR = 1.21

    def __init__(self):
        self._aud_sein_retent_registry: Dict[str, AuditSecurityInterceptorRetentionRuleRecord] = {}
        self._aud_sein_retent_audit: List[str] = []

    def upsert_retention_rule_sein(self, rec_id: str, value: float, stage: str = "SEALED") -> AuditSecurityInterceptorRetentionRuleRecord:
        """Create or update RetentionRule record with event_volume in security_interceptor."""
        aud_sein_retent_rec = AuditSecurityInterceptorRetentionRuleRecord(
            retention_rule_id=rec_id,
            audit_sein_stage=stage,
            event_volume_sein=float(value),
        )
        self._aud_sein_retent_registry[rec_id] = aud_sein_retent_rec
        self._aud_sein_retent_audit.append(f"AUD:sein:RetentionRule:{rec_id}={value:.2f}")
        return aud_sein_retent_rec

    def quantiles_retention_rule_band(self, aud_sein_retent_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for RetentionRule event_volume."""
        if not aud_sein_retent_values:
            return {"entity": "RetentionRule", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        aud_sein_retent_sorted = sorted(round(v * self.AUD_RETENTION_RULE_FACTOR + 3.4, 4) for v in aud_sein_retent_values)
        aud_sein_retent_k = len(aud_sein_retent_sorted) - 1
        aud_sein_retent_p25 = aud_sein_retent_sorted[int(0.25 * aud_sein_retent_k)]
        aud_sein_retent_p50 = aud_sein_retent_sorted[int(0.50 * aud_sein_retent_k)]
        aud_sein_retent_p90 = aud_sein_retent_sorted[int(0.90 * aud_sein_retent_k)]
        return {
            "entity": "RetentionRule",
            "metric": "event_volume",
            "p25": aud_sein_retent_p25,
            "p50": aud_sein_retent_p50,
            "p90": aud_sein_retent_p90,
        }

    def filter_retention_rule_above_sein(self, min_event_volume: float = 19.5) -> List[AuditSecurityInterceptorRetentionRuleRecord]:
        """Return RetentionRule records in security_interceptor where event_volume_sein >= threshold."""
        return [r for r in self._aud_sein_retent_registry.values() if r.event_volume_sein >= min_event_volume]

    def export_retention_rule_snapshot_sein(self) -> str:
        """Serialize RetentionRule security_interceptor registry state as JSON snapshot."""
        aud_sein_retent_rows = [
            {
                "id": r.retention_rule_id,
                "stage": r.audit_sein_stage,
                "event_volume": r.event_volume_sein,
                "score": r.compute_retention_rule_score_sein(),
            }
            for r in self._aud_sein_retent_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "security_interceptor", "entity": "RetentionRule", "rows": aud_sein_retent_rows}, indent=2)

@dataclass
class AuditSecurityInterceptorTamperProbeRecord:
    """Security Boundary Interceptor record for TamperProbe in Audit (AUD)."""
    tamper_probe_id: str
    audit_sein_stage: str = "RECORDED"
    chain_depth_sein: float = 22.4
    aud_sein_tamper_tags: List[str] = field(default_factory=lambda: ["AUD", "sein", "tamper_probe"])
    aud_sein_tamper_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tamper_probe_score_sein(self, weight: float = 1.38) -> float:
        """Evaluate sein weighted chain_depth score for TamperProbe."""
        aud_sein_tamper_raw = (self.chain_depth_sein * weight) + 2.4
        aud_sein_tamper_clamped = max(20.0, min(91.0, aud_sein_tamper_raw))
        return round(aud_sein_tamper_clamped, 4)

    def validate_tamper_probe_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify TamperProbe security_interceptor invariants and chain_depth bounds [20.0, 91.0]."""
        aud_sein_tamper_issues: List[str] = []
        if not self.tamper_probe_id:
            aud_sein_tamper_issues.append("AUD-sein-05: missing tamper_probe_id")
        if self.chain_depth_sein < 20.0 or self.chain_depth_sein > 91.0:
            aud_sein_tamper_issues.append(f"AUD-sein-05: chain_depth={self.chain_depth_sein} outside [20.0, 91.0]")
        if self.audit_sein_stage not in AUD_SECURITY_INTERCEPTOR_STATES:
            aud_sein_tamper_issues.append(f"AUD-sein-05: invalid stage {self.audit_sein_stage}")
        return len(aud_sein_tamper_issues) == 0, aud_sein_tamper_issues


class AuditSecurityInterceptorTamperProbeProcessor:
    """Security Boundary Interceptor processor for TamperProbe within Audit (AUD)."""

    AUD_TAMPER_PROBE_LIMIT = 91
    AUD_TAMPER_PROBE_FACTOR = 1.38

    def __init__(self):
        self._aud_sein_tamper_registry: Dict[str, AuditSecurityInterceptorTamperProbeRecord] = {}
        self._aud_sein_tamper_audit: List[str] = []

    def upsert_tamper_probe_sein(self, rec_id: str, value: float, stage: str = "RECORDED") -> AuditSecurityInterceptorTamperProbeRecord:
        """Create or update TamperProbe record with chain_depth in security_interceptor."""
        aud_sein_tamper_rec = AuditSecurityInterceptorTamperProbeRecord(
            tamper_probe_id=rec_id,
            audit_sein_stage=stage,
            chain_depth_sein=float(value),
        )
        self._aud_sein_tamper_registry[rec_id] = aud_sein_tamper_rec
        self._aud_sein_tamper_audit.append(f"AUD:sein:TamperProbe:{rec_id}={value:.2f}")
        return aud_sein_tamper_rec

    def audit_tamper_probe_drift(self, aud_sein_tamper_obs: List[float]) -> Dict[str, Any]:
        """Evaluate TamperProbe threshold drift and integrity digest."""
        aud_sein_tamper_breaches = [x for x in aud_sein_tamper_obs if x < 20.0 or x > 91.0]
        aud_sein_tamper_digest_src = f"AUD:sein:TamperProbe:{len(aud_sein_tamper_obs)}:{len(aud_sein_tamper_breaches)}"
        aud_sein_tamper_digest = hashlib.sha256(aud_sein_tamper_digest_src.encode("utf-8")).hexdigest()[:16]
        aud_sein_tamper_ratio = round(len(aud_sein_tamper_breaches) / float(len(aud_sein_tamper_obs)), 4) if aud_sein_tamper_obs else 0.0
        return {
            "entity": "TamperProbe",
            "total": len(aud_sein_tamper_obs),
            "breaches": len(aud_sein_tamper_breaches),
            "breach_ratio": aud_sein_tamper_ratio,
            "digest": aud_sein_tamper_digest,
        }

    def filter_tamper_probe_above_sein(self, min_chain_depth: float = 34.0) -> List[AuditSecurityInterceptorTamperProbeRecord]:
        """Return TamperProbe records in security_interceptor where chain_depth_sein >= threshold."""
        return [r for r in self._aud_sein_tamper_registry.values() if r.chain_depth_sein >= min_chain_depth]

    def export_tamper_probe_snapshot_sein(self) -> str:
        """Serialize TamperProbe security_interceptor registry state as JSON snapshot."""
        aud_sein_tamper_rows = [
            {
                "id": r.tamper_probe_id,
                "stage": r.audit_sein_stage,
                "chain_depth": r.chain_depth_sein,
                "score": r.compute_tamper_probe_score_sein(),
            }
            for r in self._aud_sein_tamper_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "security_interceptor", "entity": "TamperProbe", "rows": aud_sein_tamper_rows}, indent=2)

@dataclass
class AuditSecurityInterceptorComplianceDigestRecord:
    """Security Boundary Interceptor record for ComplianceDigest in Audit (AUD)."""
    compliance_digest_id: str
    audit_sein_stage: str = "HASHED"
    verify_latency_sein: float = 7.4
    aud_sein_compli_tags: List[str] = field(default_factory=lambda: ["AUD", "sein", "compliance_digest"])
    aud_sein_compli_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_compliance_digest_score_sein(self, weight: float = 1.55) -> float:
        """Evaluate sein weighted verify_latency score for ComplianceDigest."""
        aud_sein_compli_raw = (self.verify_latency_sein * weight) + 1.4
        aud_sein_compli_clamped = max(6.0, min(120.0, aud_sein_compli_raw))
        return round(aud_sein_compli_clamped, 4)

    def validate_compliance_digest_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ComplianceDigest security_interceptor invariants and verify_latency bounds [6.0, 120.0]."""
        aud_sein_compli_issues: List[str] = []
        if not self.compliance_digest_id:
            aud_sein_compli_issues.append("AUD-sein-06: missing compliance_digest_id")
        if self.verify_latency_sein < 6.0 or self.verify_latency_sein > 120.0:
            aud_sein_compli_issues.append(f"AUD-sein-06: verify_latency={self.verify_latency_sein} outside [6.0, 120.0]")
        if self.audit_sein_stage not in AUD_SECURITY_INTERCEPTOR_STATES:
            aud_sein_compli_issues.append(f"AUD-sein-06: invalid stage {self.audit_sein_stage}")
        return len(aud_sein_compli_issues) == 0, aud_sein_compli_issues


class AuditSecurityInterceptorComplianceDigestProcessor:
    """Security Boundary Interceptor processor for ComplianceDigest within Audit (AUD)."""

    AUD_COMPLIANCE_DIGEST_LIMIT = 120
    AUD_COMPLIANCE_DIGEST_FACTOR = 1.55

    def __init__(self):
        self._aud_sein_compli_registry: Dict[str, AuditSecurityInterceptorComplianceDigestRecord] = {}
        self._aud_sein_compli_audit: List[str] = []

    def upsert_compliance_digest_sein(self, rec_id: str, value: float, stage: str = "HASHED") -> AuditSecurityInterceptorComplianceDigestRecord:
        """Create or update ComplianceDigest record with verify_latency in security_interceptor."""
        aud_sein_compli_rec = AuditSecurityInterceptorComplianceDigestRecord(
            compliance_digest_id=rec_id,
            audit_sein_stage=stage,
            verify_latency_sein=float(value),
        )
        self._aud_sein_compli_registry[rec_id] = aud_sein_compli_rec
        self._aud_sein_compli_audit.append(f"AUD:sein:ComplianceDigest:{rec_id}={value:.2f}")
        return aud_sein_compli_rec

    def entropy_compliance_digest_buckets(self, aud_sein_compli_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for ComplianceDigest."""
        if not aud_sein_compli_points:
            return {"entity": "ComplianceDigest", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        aud_sein_compli_lo, aud_sein_compli_hi = min(aud_sein_compli_points), max(aud_sein_compli_points)
        aud_sein_compli_span = (aud_sein_compli_hi - aud_sein_compli_lo) or 1.0
        aud_sein_compli_hist = [0] * bins
        for aud_sein_compli_p in aud_sein_compli_points:
            aud_sein_compli_bi = min(bins - 1, int(((aud_sein_compli_p - aud_sein_compli_lo) / aud_sein_compli_span) * bins))
            aud_sein_compli_hist[aud_sein_compli_bi] += 1
        aud_sein_compli_tot = float(len(aud_sein_compli_points))
        aud_sein_compli_ent = -sum((c / aud_sein_compli_tot) * math.log2(c / aud_sein_compli_tot) for c in aud_sein_compli_hist if c > 0)
        return {
            "entity": "ComplianceDigest",
            "bins": aud_sein_compli_hist,
            "entropy": round(aud_sein_compli_ent, 4),
        }

    def filter_compliance_digest_above_sein(self, min_verify_latency: float = 23.5) -> List[AuditSecurityInterceptorComplianceDigestRecord]:
        """Return ComplianceDigest records in security_interceptor where verify_latency_sein >= threshold."""
        return [r for r in self._aud_sein_compli_registry.values() if r.verify_latency_sein >= min_verify_latency]

    def export_compliance_digest_snapshot_sein(self) -> str:
        """Serialize ComplianceDigest security_interceptor registry state as JSON snapshot."""
        aud_sein_compli_rows = [
            {
                "id": r.compliance_digest_id,
                "stage": r.audit_sein_stage,
                "verify_latency": r.verify_latency_sein,
                "score": r.compute_compliance_digest_score_sein(),
            }
            for r in self._aud_sein_compli_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "security_interceptor", "entity": "ComplianceDigest", "rows": aud_sein_compli_rows}, indent=2)
