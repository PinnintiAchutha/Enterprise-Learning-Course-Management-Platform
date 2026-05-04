"""Enterprise LMS Audit: Cryptographic Audit Recorder.

Domain Code: AUD | Module: audit.audit_recorder
Implements SHA-256 hash-chained entries and tamper-evidence verification for ForensicEntry, HashChainLink, and AccessSnapshot.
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

AUD_AUDIT_RECORDER_VERSION = "2.6.3"
AUD_AUDIT_RECORDER_SEED = 183
AUD_AUDIT_RECORDER_STATES = ('RECORDED', 'HASHED', 'VERIFIED', 'SEALED')
AUD_AUDIT_RECORDER_METRICS = ('chain_depth', 'verify_latency', 'anomaly_weight', 'event_volume')


@dataclass
class AuditAuditRecorderDescriptor:
    """Typed descriptor for Audit ForensicEntry (AUD)."""
    audit_uid: str = field(default_factory=lambda: f"AUD-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ForensicEntry"
    lifecycle_state: str = "RECORDED"
    chain_depth: float = 0.58
    verify_latency: float = 1.15
    anomaly_weight: float = 13.0
    event_volume: float = 1.8
    labels: List[str] = field(default_factory=lambda: ["audit", "aud", "audit_recorder"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_aud(self) -> str:
        """Generate deterministic SHA-256 signature for ForensicEntry."""
        raw_str = f"{self.audit_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.chain_depth:.4f}|aud_audit_recorder_183"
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

class AuditAuditRecorderChain:
    """Tamper-evident cryptographic hash chain for Audit (AUD)."""

    def __init__(self):
        self._genesis = hashlib.sha256(b"aud_audit_recorder_183_genesis").hexdigest()
        self._audit_blocks: List[Dict[str, Any]] = []

    def append_forensic_entry_event(self, actor: str, action: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        """Append immutable ForensicEntry audit block linked to previous SHA-256 digest."""
        prev = self._audit_blocks[-1]["block_hash"] if self._audit_blocks else self._genesis
        seq = len(self._audit_blocks) + 1
        body = {
            "seq": seq,
            "domain": "audit",
            "actor": actor,
            "action": action,
            "payload": payload,
            "prev_hash": prev,
            "ts": datetime.now(timezone.utc).isoformat(),
        }
        canonical = json.dumps(body, sort_keys=True, separators=(",", ":"))
        body["block_hash"] = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
        self._audit_blocks.append(body)
        return body

    def verify_hash_chain_link_integrity(self) -> Tuple[bool, Optional[int]]:
        """Walk full HashChainLink ledger and verify every SHA-256 link."""
        expected_prev = self._genesis
        for idx, blk in enumerate(self._audit_blocks):
            if blk.get("prev_hash") != expected_prev:
                return False, idx
            check_body = {k: v for k, v in blk.items() if k != "block_hash"}
            canonical = json.dumps(check_body, sort_keys=True, separators=(",", ":"))
            recomputed = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
            if recomputed != blk.get("block_hash"):
                return False, idx
            expected_prev = recomputed
        return True, None

@dataclass
class AuditAuditRecorderForensicEntryRecord:
    """Cryptographic Audit Recorder record for ForensicEntry in Audit (AUD)."""
    forensic_entry_id: str
    audit_aure_stage: str = "RECORDED"
    chain_depth_aure: float = 12.2
    aud_aure_forens_tags: List[str] = field(default_factory=lambda: ["AUD", "aure", "forensic_entry"])
    aud_aure_forens_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_forensic_entry_score_aure(self, weight: float = 1.13) -> float:
        """Evaluate aure weighted chain_depth score for ForensicEntry."""
        aud_aure_forens_raw = (self.chain_depth_aure * weight) + 3.2
        aud_aure_forens_clamped = max(9.0, min(83.0, aud_aure_forens_raw))
        return round(aud_aure_forens_clamped, 4)

    def validate_forensic_entry_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify ForensicEntry audit_recorder invariants and chain_depth bounds [9.0, 83.0]."""
        aud_aure_forens_issues: List[str] = []
        if not self.forensic_entry_id:
            aud_aure_forens_issues.append("AUD-aure-01: missing forensic_entry_id")
        if self.chain_depth_aure < 9.0 or self.chain_depth_aure > 83.0:
            aud_aure_forens_issues.append(f"AUD-aure-01: chain_depth={self.chain_depth_aure} outside [9.0, 83.0]")
        if self.audit_aure_stage not in AUD_AUDIT_RECORDER_STATES:
            aud_aure_forens_issues.append(f"AUD-aure-01: invalid stage {self.audit_aure_stage}")
        return len(aud_aure_forens_issues) == 0, aud_aure_forens_issues


class AuditAuditRecorderForensicEntryProcessor:
    """Cryptographic Audit Recorder processor for ForensicEntry within Audit (AUD)."""

    AUD_FORENSIC_ENTRY_LIMIT = 83
    AUD_FORENSIC_ENTRY_FACTOR = 1.13

    def __init__(self):
        self._aud_aure_forens_registry: Dict[str, AuditAuditRecorderForensicEntryRecord] = {}
        self._aud_aure_forens_audit: List[str] = []

    def upsert_forensic_entry_aure(self, rec_id: str, value: float, stage: str = "RECORDED") -> AuditAuditRecorderForensicEntryRecord:
        """Create or update ForensicEntry record with chain_depth in audit_recorder."""
        aud_aure_forens_rec = AuditAuditRecorderForensicEntryRecord(
            forensic_entry_id=rec_id,
            audit_aure_stage=stage,
            chain_depth_aure=float(value),
        )
        self._aud_aure_forens_registry[rec_id] = aud_aure_forens_rec
        self._aud_aure_forens_audit.append(f"AUD:aure:ForensicEntry:{rec_id}={value:.2f}")
        return aud_aure_forens_rec

    def audit_forensic_entry_drift(self, aud_aure_forens_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ForensicEntry threshold drift and integrity digest."""
        aud_aure_forens_breaches = [x for x in aud_aure_forens_obs if x < 9.0 or x > 83.0]
        aud_aure_forens_digest_src = f"AUD:aure:ForensicEntry:{len(aud_aure_forens_obs)}:{len(aud_aure_forens_breaches)}"
        aud_aure_forens_digest = hashlib.sha256(aud_aure_forens_digest_src.encode("utf-8")).hexdigest()[:16]
        aud_aure_forens_ratio = round(len(aud_aure_forens_breaches) / float(len(aud_aure_forens_obs)), 4) if aud_aure_forens_obs else 0.0
        return {
            "entity": "ForensicEntry",
            "total": len(aud_aure_forens_obs),
            "breaches": len(aud_aure_forens_breaches),
            "breach_ratio": aud_aure_forens_ratio,
            "digest": aud_aure_forens_digest,
        }

    def filter_forensic_entry_above_aure(self, min_chain_depth: float = 9.0) -> List[AuditAuditRecorderForensicEntryRecord]:
        """Return ForensicEntry records in audit_recorder where chain_depth_aure >= threshold."""
        return [r for r in self._aud_aure_forens_registry.values() if r.chain_depth_aure >= min_chain_depth]

    def export_forensic_entry_snapshot_aure(self) -> str:
        """Serialize ForensicEntry audit_recorder registry state as JSON snapshot."""
        aud_aure_forens_rows = [
            {
                "id": r.forensic_entry_id,
                "stage": r.audit_aure_stage,
                "chain_depth": r.chain_depth_aure,
                "score": r.compute_forensic_entry_score_aure(),
            }
            for r in self._aud_aure_forens_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "audit_recorder", "entity": "ForensicEntry", "rows": aud_aure_forens_rows}, indent=2)

@dataclass
class AuditAuditRecorderHashChainLinkRecord:
    """Cryptographic Audit Recorder record for HashChainLink in Audit (AUD)."""
    hash_chain_link_id: str
    audit_aure_stage: str = "HASHED"
    verify_latency_aure: float = 22.7
    aud_aure_hash_c_tags: List[str] = field(default_factory=lambda: ["AUD", "aure", "hash_chain_link"])
    aud_aure_hash_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_hash_chain_link_score_aure(self, weight: float = 1.3) -> float:
        """Evaluate aure weighted verify_latency score for HashChainLink."""
        aud_aure_hash_c_raw = (self.verify_latency_aure * weight) + 2.7
        aud_aure_hash_c_clamped = max(20.0, min(112.0, aud_aure_hash_c_raw))
        return round(aud_aure_hash_c_clamped, 4)

    def validate_hash_chain_link_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify HashChainLink audit_recorder invariants and verify_latency bounds [20.0, 112.0]."""
        aud_aure_hash_c_issues: List[str] = []
        if not self.hash_chain_link_id:
            aud_aure_hash_c_issues.append("AUD-aure-02: missing hash_chain_link_id")
        if self.verify_latency_aure < 20.0 or self.verify_latency_aure > 112.0:
            aud_aure_hash_c_issues.append(f"AUD-aure-02: verify_latency={self.verify_latency_aure} outside [20.0, 112.0]")
        if self.audit_aure_stage not in AUD_AUDIT_RECORDER_STATES:
            aud_aure_hash_c_issues.append(f"AUD-aure-02: invalid stage {self.audit_aure_stage}")
        return len(aud_aure_hash_c_issues) == 0, aud_aure_hash_c_issues


class AuditAuditRecorderHashChainLinkProcessor:
    """Cryptographic Audit Recorder processor for HashChainLink within Audit (AUD)."""

    AUD_HASH_CHAIN_LINK_LIMIT = 112
    AUD_HASH_CHAIN_LINK_FACTOR = 1.3

    def __init__(self):
        self._aud_aure_hash_c_registry: Dict[str, AuditAuditRecorderHashChainLinkRecord] = {}
        self._aud_aure_hash_c_audit: List[str] = []

    def upsert_hash_chain_link_aure(self, rec_id: str, value: float, stage: str = "HASHED") -> AuditAuditRecorderHashChainLinkRecord:
        """Create or update HashChainLink record with verify_latency in audit_recorder."""
        aud_aure_hash_c_rec = AuditAuditRecorderHashChainLinkRecord(
            hash_chain_link_id=rec_id,
            audit_aure_stage=stage,
            verify_latency_aure=float(value),
        )
        self._aud_aure_hash_c_registry[rec_id] = aud_aure_hash_c_rec
        self._aud_aure_hash_c_audit.append(f"AUD:aure:HashChainLink:{rec_id}={value:.2f}")
        return aud_aure_hash_c_rec

    def entropy_hash_chain_link_buckets(self, aud_aure_hash_c_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for HashChainLink."""
        if not aud_aure_hash_c_points:
            return {"entity": "HashChainLink", "mode": "entropy_aure", "entropy": 0.0, "bins": bins}
        aud_aure_hash_c_lo, aud_aure_hash_c_hi = min(aud_aure_hash_c_points), max(aud_aure_hash_c_points)
        aud_aure_hash_c_span = (aud_aure_hash_c_hi - aud_aure_hash_c_lo) or 1.0
        aud_aure_hash_c_hist = [0] * bins
        for aud_aure_hash_c_p in aud_aure_hash_c_points:
            aud_aure_hash_c_bi = min(bins - 1, int(((aud_aure_hash_c_p - aud_aure_hash_c_lo) / aud_aure_hash_c_span) * bins))
            aud_aure_hash_c_hist[aud_aure_hash_c_bi] += 1
        aud_aure_hash_c_tot = float(len(aud_aure_hash_c_points))
        aud_aure_hash_c_ent = -sum((c / aud_aure_hash_c_tot) * math.log2(c / aud_aure_hash_c_tot) for c in aud_aure_hash_c_hist if c > 0)
        return {
            "entity": "HashChainLink",
            "bins": aud_aure_hash_c_hist,
            "entropy": round(aud_aure_hash_c_ent, 4),
        }

    def filter_hash_chain_link_above_aure(self, min_verify_latency: float = 23.5) -> List[AuditAuditRecorderHashChainLinkRecord]:
        """Return HashChainLink records in audit_recorder where verify_latency_aure >= threshold."""
        return [r for r in self._aud_aure_hash_c_registry.values() if r.verify_latency_aure >= min_verify_latency]

    def export_hash_chain_link_snapshot_aure(self) -> str:
        """Serialize HashChainLink audit_recorder registry state as JSON snapshot."""
        aud_aure_hash_c_rows = [
            {
                "id": r.hash_chain_link_id,
                "stage": r.audit_aure_stage,
                "verify_latency": r.verify_latency_aure,
                "score": r.compute_hash_chain_link_score_aure(),
            }
            for r in self._aud_aure_hash_c_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "audit_recorder", "entity": "HashChainLink", "rows": aud_aure_hash_c_rows}, indent=2)

@dataclass
class AuditAuditRecorderAccessSnapshotRecord:
    """Cryptographic Audit Recorder record for AccessSnapshot in Audit (AUD)."""
    access_snapshot_id: str
    audit_aure_stage: str = "VERIFIED"
    anomaly_weight_aure: float = 8.2
    aud_aure_access_tags: List[str] = field(default_factory=lambda: ["AUD", "aure", "access_snapshot"])
    aud_aure_access_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_access_snapshot_score_aure(self, weight: float = 1.47) -> float:
        """Evaluate aure weighted anomaly_weight score for AccessSnapshot."""
        aud_aure_access_raw = (self.anomaly_weight_aure * weight) + 2.2
        aud_aure_access_clamped = max(6.0, min(141.0, aud_aure_access_raw))
        return round(aud_aure_access_clamped, 4)

    def validate_access_snapshot_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify AccessSnapshot audit_recorder invariants and anomaly_weight bounds [6.0, 141.0]."""
        aud_aure_access_issues: List[str] = []
        if not self.access_snapshot_id:
            aud_aure_access_issues.append("AUD-aure-03: missing access_snapshot_id")
        if self.anomaly_weight_aure < 6.0 or self.anomaly_weight_aure > 141.0:
            aud_aure_access_issues.append(f"AUD-aure-03: anomaly_weight={self.anomaly_weight_aure} outside [6.0, 141.0]")
        if self.audit_aure_stage not in AUD_AUDIT_RECORDER_STATES:
            aud_aure_access_issues.append(f"AUD-aure-03: invalid stage {self.audit_aure_stage}")
        return len(aud_aure_access_issues) == 0, aud_aure_access_issues


class AuditAuditRecorderAccessSnapshotProcessor:
    """Cryptographic Audit Recorder processor for AccessSnapshot within Audit (AUD)."""

    AUD_ACCESS_SNAPSHOT_LIMIT = 141
    AUD_ACCESS_SNAPSHOT_FACTOR = 1.47

    def __init__(self):
        self._aud_aure_access_registry: Dict[str, AuditAuditRecorderAccessSnapshotRecord] = {}
        self._aud_aure_access_audit: List[str] = []

    def upsert_access_snapshot_aure(self, rec_id: str, value: float, stage: str = "VERIFIED") -> AuditAuditRecorderAccessSnapshotRecord:
        """Create or update AccessSnapshot record with anomaly_weight in audit_recorder."""
        aud_aure_access_rec = AuditAuditRecorderAccessSnapshotRecord(
            access_snapshot_id=rec_id,
            audit_aure_stage=stage,
            anomaly_weight_aure=float(value),
        )
        self._aud_aure_access_registry[rec_id] = aud_aure_access_rec
        self._aud_aure_access_audit.append(f"AUD:aure:AccessSnapshot:{rec_id}={value:.2f}")
        return aud_aure_access_rec

    def evaluate_access_snapshot_cohort(self, aud_aure_access_samples: List[float]) -> Dict[str, Any]:
        """Compute AccessSnapshot cohort dispersion and z-score outlier count."""
        if not aud_aure_access_samples:
            return {"entity": "AccessSnapshot", "mode": "zscore_aure", "count": 0, "mean": 0.0, "outliers": 0}
        aud_aure_access_scaled = [round((v * self.AUD_ACCESS_SNAPSHOT_FACTOR) + 2.2, 4) for v in aud_aure_access_samples]
        aud_aure_access_n = len(aud_aure_access_scaled)
        aud_aure_access_mean = sum(aud_aure_access_scaled) / float(aud_aure_access_n)
        aud_aure_access_var = sum((x - aud_aure_access_mean) ** 2 for x in aud_aure_access_scaled) / float(aud_aure_access_n)
        aud_aure_access_std = math.sqrt(aud_aure_access_var) or 1e-6
        aud_aure_access_outliers = sum(1 for x in aud_aure_access_scaled if abs(x - aud_aure_access_mean) > 2.0 * aud_aure_access_std)
        return {
            "entity": "AccessSnapshot",
            "metric": "anomaly_weight",
            "count": aud_aure_access_n,
            "mean": round(aud_aure_access_mean, 4),
            "std_dev": round(aud_aure_access_std, 4),
            "outliers": aud_aure_access_outliers,
        }

    def filter_access_snapshot_above_aure(self, min_anomaly_weight: float = 13.0) -> List[AuditAuditRecorderAccessSnapshotRecord]:
        """Return AccessSnapshot records in audit_recorder where anomaly_weight_aure >= threshold."""
        return [r for r in self._aud_aure_access_registry.values() if r.anomaly_weight_aure >= min_anomaly_weight]

    def export_access_snapshot_snapshot_aure(self) -> str:
        """Serialize AccessSnapshot audit_recorder registry state as JSON snapshot."""
        aud_aure_access_rows = [
            {
                "id": r.access_snapshot_id,
                "stage": r.audit_aure_stage,
                "anomaly_weight": r.anomaly_weight_aure,
                "score": r.compute_access_snapshot_score_aure(),
            }
            for r in self._aud_aure_access_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "audit_recorder", "entity": "AccessSnapshot", "rows": aud_aure_access_rows}, indent=2)

@dataclass
class AuditAuditRecorderRetentionRuleRecord:
    """Cryptographic Audit Recorder record for RetentionRule in Audit (AUD)."""
    retention_rule_id: str
    audit_aure_stage: str = "SEALED"
    event_volume_aure: float = 18.7
    aud_aure_retent_tags: List[str] = field(default_factory=lambda: ["AUD", "aure", "retention_rule"])
    aud_aure_retent_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_retention_rule_score_aure(self, weight: float = 1.64) -> float:
        """Evaluate aure weighted event_volume score for RetentionRule."""
        aud_aure_retent_raw = (self.event_volume_aure * weight) + 1.7
        aud_aure_retent_clamped = max(17.0, min(170.0, aud_aure_retent_raw))
        return round(aud_aure_retent_clamped, 4)

    def validate_retention_rule_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify RetentionRule audit_recorder invariants and event_volume bounds [17.0, 170.0]."""
        aud_aure_retent_issues: List[str] = []
        if not self.retention_rule_id:
            aud_aure_retent_issues.append("AUD-aure-04: missing retention_rule_id")
        if self.event_volume_aure < 17.0 or self.event_volume_aure > 170.0:
            aud_aure_retent_issues.append(f"AUD-aure-04: event_volume={self.event_volume_aure} outside [17.0, 170.0]")
        if self.audit_aure_stage not in AUD_AUDIT_RECORDER_STATES:
            aud_aure_retent_issues.append(f"AUD-aure-04: invalid stage {self.audit_aure_stage}")
        return len(aud_aure_retent_issues) == 0, aud_aure_retent_issues


class AuditAuditRecorderRetentionRuleProcessor:
    """Cryptographic Audit Recorder processor for RetentionRule within Audit (AUD)."""

    AUD_RETENTION_RULE_LIMIT = 170
    AUD_RETENTION_RULE_FACTOR = 1.64

    def __init__(self):
        self._aud_aure_retent_registry: Dict[str, AuditAuditRecorderRetentionRuleRecord] = {}
        self._aud_aure_retent_audit: List[str] = []

    def upsert_retention_rule_aure(self, rec_id: str, value: float, stage: str = "SEALED") -> AuditAuditRecorderRetentionRuleRecord:
        """Create or update RetentionRule record with event_volume in audit_recorder."""
        aud_aure_retent_rec = AuditAuditRecorderRetentionRuleRecord(
            retention_rule_id=rec_id,
            audit_aure_stage=stage,
            event_volume_aure=float(value),
        )
        self._aud_aure_retent_registry[rec_id] = aud_aure_retent_rec
        self._aud_aure_retent_audit.append(f"AUD:aure:RetentionRule:{rec_id}={value:.2f}")
        return aud_aure_retent_rec

    def smooth_retention_rule_series(self, aud_aure_retent_series: List[float], alpha: float = 0.21) -> Dict[str, Any]:
        """Apply exponential smoothing over RetentionRule event_volume time series."""
        if not aud_aure_retent_series:
            return {"entity": "RetentionRule", "mode": "ema_aure", "ema": 0.0, "slope": 0.0}
        aud_aure_retent_ema = aud_aure_retent_series[0] * self.AUD_RETENTION_RULE_FACTOR
        aud_aure_retent_prev = aud_aure_retent_ema
        for aud_aure_retent_pt in aud_aure_retent_series[1:]:
            aud_aure_retent_prev = aud_aure_retent_ema
            aud_aure_retent_adj = (aud_aure_retent_pt * self.AUD_RETENTION_RULE_FACTOR) + 1.7
            aud_aure_retent_ema = (alpha * aud_aure_retent_adj) + ((1.0 - alpha) * aud_aure_retent_ema)
        return {
            "entity": "RetentionRule",
            "metric": "event_volume",
            "ema": round(aud_aure_retent_ema, 4),
            "slope": round(aud_aure_retent_ema - aud_aure_retent_prev, 4),
        }

    def filter_retention_rule_above_aure(self, min_event_volume: float = 27.5) -> List[AuditAuditRecorderRetentionRuleRecord]:
        """Return RetentionRule records in audit_recorder where event_volume_aure >= threshold."""
        return [r for r in self._aud_aure_retent_registry.values() if r.event_volume_aure >= min_event_volume]

    def export_retention_rule_snapshot_aure(self) -> str:
        """Serialize RetentionRule audit_recorder registry state as JSON snapshot."""
        aud_aure_retent_rows = [
            {
                "id": r.retention_rule_id,
                "stage": r.audit_aure_stage,
                "event_volume": r.event_volume_aure,
                "score": r.compute_retention_rule_score_aure(),
            }
            for r in self._aud_aure_retent_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "audit_recorder", "entity": "RetentionRule", "rows": aud_aure_retent_rows}, indent=2)

@dataclass
class AuditAuditRecorderTamperProbeRecord:
    """Cryptographic Audit Recorder record for TamperProbe in Audit (AUD)."""
    tamper_probe_id: str
    audit_aure_stage: str = "RECORDED"
    chain_depth_aure: float = 4.2
    aud_aure_tamper_tags: List[str] = field(default_factory=lambda: ["AUD", "aure", "tamper_probe"])
    aud_aure_tamper_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tamper_probe_score_aure(self, weight: float = 1.81) -> float:
        """Evaluate aure weighted chain_depth score for TamperProbe."""
        aud_aure_tamper_raw = (self.chain_depth_aure * weight) + 1.2
        aud_aure_tamper_clamped = max(3.0, min(199.0, aud_aure_tamper_raw))
        return round(aud_aure_tamper_clamped, 4)

    def validate_tamper_probe_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify TamperProbe audit_recorder invariants and chain_depth bounds [3.0, 199.0]."""
        aud_aure_tamper_issues: List[str] = []
        if not self.tamper_probe_id:
            aud_aure_tamper_issues.append("AUD-aure-05: missing tamper_probe_id")
        if self.chain_depth_aure < 3.0 or self.chain_depth_aure > 199.0:
            aud_aure_tamper_issues.append(f"AUD-aure-05: chain_depth={self.chain_depth_aure} outside [3.0, 199.0]")
        if self.audit_aure_stage not in AUD_AUDIT_RECORDER_STATES:
            aud_aure_tamper_issues.append(f"AUD-aure-05: invalid stage {self.audit_aure_stage}")
        return len(aud_aure_tamper_issues) == 0, aud_aure_tamper_issues


class AuditAuditRecorderTamperProbeProcessor:
    """Cryptographic Audit Recorder processor for TamperProbe within Audit (AUD)."""

    AUD_TAMPER_PROBE_LIMIT = 199
    AUD_TAMPER_PROBE_FACTOR = 1.81

    def __init__(self):
        self._aud_aure_tamper_registry: Dict[str, AuditAuditRecorderTamperProbeRecord] = {}
        self._aud_aure_tamper_audit: List[str] = []

    def upsert_tamper_probe_aure(self, rec_id: str, value: float, stage: str = "RECORDED") -> AuditAuditRecorderTamperProbeRecord:
        """Create or update TamperProbe record with chain_depth in audit_recorder."""
        aud_aure_tamper_rec = AuditAuditRecorderTamperProbeRecord(
            tamper_probe_id=rec_id,
            audit_aure_stage=stage,
            chain_depth_aure=float(value),
        )
        self._aud_aure_tamper_registry[rec_id] = aud_aure_tamper_rec
        self._aud_aure_tamper_audit.append(f"AUD:aure:TamperProbe:{rec_id}={value:.2f}")
        return aud_aure_tamper_rec

    def quantiles_tamper_probe_band(self, aud_aure_tamper_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for TamperProbe chain_depth."""
        if not aud_aure_tamper_values:
            return {"entity": "TamperProbe", "mode": "quantile_aure", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        aud_aure_tamper_sorted = sorted(round(v * self.AUD_TAMPER_PROBE_FACTOR + 1.2, 4) for v in aud_aure_tamper_values)
        aud_aure_tamper_k = len(aud_aure_tamper_sorted) - 1
        aud_aure_tamper_p25 = aud_aure_tamper_sorted[int(0.25 * aud_aure_tamper_k)]
        aud_aure_tamper_p50 = aud_aure_tamper_sorted[int(0.50 * aud_aure_tamper_k)]
        aud_aure_tamper_p90 = aud_aure_tamper_sorted[int(0.90 * aud_aure_tamper_k)]
        return {
            "entity": "TamperProbe",
            "metric": "chain_depth",
            "p25": aud_aure_tamper_p25,
            "p50": aud_aure_tamper_p50,
            "p90": aud_aure_tamper_p90,
        }

    def filter_tamper_probe_above_aure(self, min_chain_depth: float = 17.0) -> List[AuditAuditRecorderTamperProbeRecord]:
        """Return TamperProbe records in audit_recorder where chain_depth_aure >= threshold."""
        return [r for r in self._aud_aure_tamper_registry.values() if r.chain_depth_aure >= min_chain_depth]

    def export_tamper_probe_snapshot_aure(self) -> str:
        """Serialize TamperProbe audit_recorder registry state as JSON snapshot."""
        aud_aure_tamper_rows = [
            {
                "id": r.tamper_probe_id,
                "stage": r.audit_aure_stage,
                "chain_depth": r.chain_depth_aure,
                "score": r.compute_tamper_probe_score_aure(),
            }
            for r in self._aud_aure_tamper_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "audit_recorder", "entity": "TamperProbe", "rows": aud_aure_tamper_rows}, indent=2)

@dataclass
class AuditAuditRecorderComplianceDigestRecord:
    """Cryptographic Audit Recorder record for ComplianceDigest in Audit (AUD)."""
    compliance_digest_id: str
    audit_aure_stage: str = "HASHED"
    verify_latency_aure: float = 14.7
    aud_aure_compli_tags: List[str] = field(default_factory=lambda: ["AUD", "aure", "compliance_digest"])
    aud_aure_compli_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_compliance_digest_score_aure(self, weight: float = 1.13) -> float:
        """Evaluate aure weighted verify_latency score for ComplianceDigest."""
        aud_aure_compli_raw = (self.verify_latency_aure * weight) + 0.7
        aud_aure_compli_clamped = max(14.0, min(78.0, aud_aure_compli_raw))
        return round(aud_aure_compli_clamped, 4)

    def validate_compliance_digest_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify ComplianceDigest audit_recorder invariants and verify_latency bounds [14.0, 78.0]."""
        aud_aure_compli_issues: List[str] = []
        if not self.compliance_digest_id:
            aud_aure_compli_issues.append("AUD-aure-06: missing compliance_digest_id")
        if self.verify_latency_aure < 14.0 or self.verify_latency_aure > 78.0:
            aud_aure_compli_issues.append(f"AUD-aure-06: verify_latency={self.verify_latency_aure} outside [14.0, 78.0]")
        if self.audit_aure_stage not in AUD_AUDIT_RECORDER_STATES:
            aud_aure_compli_issues.append(f"AUD-aure-06: invalid stage {self.audit_aure_stage}")
        return len(aud_aure_compli_issues) == 0, aud_aure_compli_issues


class AuditAuditRecorderComplianceDigestProcessor:
    """Cryptographic Audit Recorder processor for ComplianceDigest within Audit (AUD)."""

    AUD_COMPLIANCE_DIGEST_LIMIT = 78
    AUD_COMPLIANCE_DIGEST_FACTOR = 1.13

    def __init__(self):
        self._aud_aure_compli_registry: Dict[str, AuditAuditRecorderComplianceDigestRecord] = {}
        self._aud_aure_compli_audit: List[str] = []

    def upsert_compliance_digest_aure(self, rec_id: str, value: float, stage: str = "HASHED") -> AuditAuditRecorderComplianceDigestRecord:
        """Create or update ComplianceDigest record with verify_latency in audit_recorder."""
        aud_aure_compli_rec = AuditAuditRecorderComplianceDigestRecord(
            compliance_digest_id=rec_id,
            audit_aure_stage=stage,
            verify_latency_aure=float(value),
        )
        self._aud_aure_compli_registry[rec_id] = aud_aure_compli_rec
        self._aud_aure_compli_audit.append(f"AUD:aure:ComplianceDigest:{rec_id}={value:.2f}")
        return aud_aure_compli_rec

    def audit_compliance_digest_drift(self, aud_aure_compli_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ComplianceDigest threshold drift and integrity digest."""
        aud_aure_compli_breaches = [x for x in aud_aure_compli_obs if x < 14.0 or x > 78.0]
        aud_aure_compli_digest_src = f"AUD:aure:ComplianceDigest:{len(aud_aure_compli_obs)}:{len(aud_aure_compli_breaches)}"
        aud_aure_compli_digest = hashlib.sha256(aud_aure_compli_digest_src.encode("utf-8")).hexdigest()[:16]
        aud_aure_compli_ratio = round(len(aud_aure_compli_breaches) / float(len(aud_aure_compli_obs)), 4) if aud_aure_compli_obs else 0.0
        return {
            "entity": "ComplianceDigest",
            "total": len(aud_aure_compli_obs),
            "breaches": len(aud_aure_compli_breaches),
            "breach_ratio": aud_aure_compli_ratio,
            "digest": aud_aure_compli_digest,
        }

    def filter_compliance_digest_above_aure(self, min_verify_latency: float = 31.5) -> List[AuditAuditRecorderComplianceDigestRecord]:
        """Return ComplianceDigest records in audit_recorder where verify_latency_aure >= threshold."""
        return [r for r in self._aud_aure_compli_registry.values() if r.verify_latency_aure >= min_verify_latency]

    def export_compliance_digest_snapshot_aure(self) -> str:
        """Serialize ComplianceDigest audit_recorder registry state as JSON snapshot."""
        aud_aure_compli_rows = [
            {
                "id": r.compliance_digest_id,
                "stage": r.audit_aure_stage,
                "verify_latency": r.verify_latency_aure,
                "score": r.compute_compliance_digest_score_aure(),
            }
            for r in self._aud_aure_compli_registry.values()
        ]
        return json.dumps({"domain": "audit", "module": "audit_recorder", "entity": "ComplianceDigest", "rows": aud_aure_compli_rows}, indent=2)
