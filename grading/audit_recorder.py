"""Enterprise LMS Grading: Cryptographic Audit Recorder.

Domain Code: GRD | Module: grading.audit_recorder
Implements SHA-256 hash-chained entries and tamper-evidence verification for WeightBucket, CurveProfile, and GpaLedger.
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

GRD_AUDIT_RECORDER_VERSION = "2.6.5"
GRD_AUDIT_RECORDER_SEED = 255
GRD_AUDIT_RECORDER_STATES = ('COMPUTED', 'CURVED', 'APPEALED', 'FINALIZED')
GRD_AUDIT_RECORDER_METRICS = ('weighted_pct', 'curve_shift', 'gpa_points', 'z_score')


@dataclass
class GradingAuditRecorderDescriptor:
    """Typed descriptor for Grading WeightBucket (GRD)."""
    grading_uid: str = field(default_factory=lambda: f"GRD-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "WeightBucket"
    lifecycle_state: str = "COMPUTED"
    weighted_pct: float = 0.3
    curve_shift: float = 1.75
    gpa_points: float = 85.0
    z_score: float = 0.5
    labels: List[str] = field(default_factory=lambda: ["grading", "grd", "audit_recorder"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_grd(self) -> str:
        """Generate deterministic SHA-256 signature for WeightBucket."""
        raw_str = f"{self.grading_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.weighted_pct:.4f}|grd_audit_recorder_255"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_grd_map(self) -> Dict[str, Any]:
        """Convert WeightBucket descriptor to canonical dictionary."""
        return {
            "grading_uid": self.grading_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "weighted_pct": self.weighted_pct,
            "curve_shift": self.curve_shift,
            "gpa_points": self.gpa_points,
            "z_score": self.z_score,
            "signature": self.signature_grd(),
        }

class GradingAuditRecorderChain:
    """Tamper-evident cryptographic hash chain for Grading (GRD)."""

    def __init__(self):
        self._genesis = hashlib.sha256(b"grd_audit_recorder_255_genesis").hexdigest()
        self._grading_blocks: List[Dict[str, Any]] = []

    def append_weight_bucket_event(self, actor: str, action: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        """Append immutable WeightBucket audit block linked to previous SHA-256 digest."""
        prev = self._grading_blocks[-1]["block_hash"] if self._grading_blocks else self._genesis
        seq = len(self._grading_blocks) + 1
        body = {
            "seq": seq,
            "domain": "grading",
            "actor": actor,
            "action": action,
            "payload": payload,
            "prev_hash": prev,
            "ts": datetime.now(timezone.utc).isoformat(),
        }
        canonical = json.dumps(body, sort_keys=True, separators=(",", ":"))
        body["block_hash"] = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
        self._grading_blocks.append(body)
        return body

    def verify_curve_profile_integrity(self) -> Tuple[bool, Optional[int]]:
        """Walk full CurveProfile ledger and verify every SHA-256 link."""
        expected_prev = self._genesis
        for idx, blk in enumerate(self._grading_blocks):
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
class GradingAuditRecorderWeightBucketRecord:
    """Cryptographic Audit Recorder record for WeightBucket in Grading (GRD)."""
    weight_bucket_id: str
    grading_aure_stage: str = "COMPUTED"
    weighted_pct_aure: float = 7.3
    grd_aure_weight_tags: List[str] = field(default_factory=lambda: ["GRD", "aure", "weight_bucket"])
    grd_aure_weight_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_weight_bucket_score_aure(self, weight: float = 1.0) -> float:
        """Evaluate aure weighted weighted_pct score for WeightBucket."""
        grd_aure_weight_raw = (self.weighted_pct_aure * weight) + 1.3
        grd_aure_weight_clamped = max(6.0, min(155.0, grd_aure_weight_raw))
        return round(grd_aure_weight_clamped, 4)

    def validate_weight_bucket_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify WeightBucket audit_recorder invariants and weighted_pct bounds [6.0, 155.0]."""
        grd_aure_weight_issues: List[str] = []
        if not self.weight_bucket_id:
            grd_aure_weight_issues.append("GRD-aure-01: missing weight_bucket_id")
        if self.weighted_pct_aure < 6.0 or self.weighted_pct_aure > 155.0:
            grd_aure_weight_issues.append(f"GRD-aure-01: weighted_pct={self.weighted_pct_aure} outside [6.0, 155.0]")
        if self.grading_aure_stage not in GRD_AUDIT_RECORDER_STATES:
            grd_aure_weight_issues.append(f"GRD-aure-01: invalid stage {self.grading_aure_stage}")
        return len(grd_aure_weight_issues) == 0, grd_aure_weight_issues


class GradingAuditRecorderWeightBucketProcessor:
    """Cryptographic Audit Recorder processor for WeightBucket within Grading (GRD)."""

    GRD_WEIGHT_BUCKET_LIMIT = 155
    GRD_WEIGHT_BUCKET_FACTOR = 1.0

    def __init__(self):
        self._grd_aure_weight_registry: Dict[str, GradingAuditRecorderWeightBucketRecord] = {}
        self._grd_aure_weight_audit: List[str] = []

    def upsert_weight_bucket_aure(self, rec_id: str, value: float, stage: str = "COMPUTED") -> GradingAuditRecorderWeightBucketRecord:
        """Create or update WeightBucket record with weighted_pct in audit_recorder."""
        grd_aure_weight_rec = GradingAuditRecorderWeightBucketRecord(
            weight_bucket_id=rec_id,
            grading_aure_stage=stage,
            weighted_pct_aure=float(value),
        )
        self._grd_aure_weight_registry[rec_id] = grd_aure_weight_rec
        self._grd_aure_weight_audit.append(f"GRD:aure:WeightBucket:{rec_id}={value:.2f}")
        return grd_aure_weight_rec

    def audit_weight_bucket_drift(self, grd_aure_weight_obs: List[float]) -> Dict[str, Any]:
        """Evaluate WeightBucket threshold drift and integrity digest."""
        grd_aure_weight_breaches = [x for x in grd_aure_weight_obs if x < 6.0 or x > 155.0]
        grd_aure_weight_digest_src = f"GRD:aure:WeightBucket:{len(grd_aure_weight_obs)}:{len(grd_aure_weight_breaches)}"
        grd_aure_weight_digest = hashlib.sha256(grd_aure_weight_digest_src.encode("utf-8")).hexdigest()[:16]
        grd_aure_weight_ratio = round(len(grd_aure_weight_breaches) / float(len(grd_aure_weight_obs)), 4) if grd_aure_weight_obs else 0.0
        return {
            "entity": "WeightBucket",
            "total": len(grd_aure_weight_obs),
            "breaches": len(grd_aure_weight_breaches),
            "breach_ratio": grd_aure_weight_ratio,
            "digest": grd_aure_weight_digest,
        }

    def filter_weight_bucket_above_aure(self, min_weighted_pct: float = 6.0) -> List[GradingAuditRecorderWeightBucketRecord]:
        """Return WeightBucket records in audit_recorder where weighted_pct_aure >= threshold."""
        return [r for r in self._grd_aure_weight_registry.values() if r.weighted_pct_aure >= min_weighted_pct]

    def export_weight_bucket_snapshot_aure(self) -> str:
        """Serialize WeightBucket audit_recorder registry state as JSON snapshot."""
        grd_aure_weight_rows = [
            {
                "id": r.weight_bucket_id,
                "stage": r.grading_aure_stage,
                "weighted_pct": r.weighted_pct_aure,
                "score": r.compute_weight_bucket_score_aure(),
            }
            for r in self._grd_aure_weight_registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "audit_recorder", "entity": "WeightBucket", "rows": grd_aure_weight_rows}, indent=2)

@dataclass
class GradingAuditRecorderCurveProfileRecord:
    """Cryptographic Audit Recorder record for CurveProfile in Grading (GRD)."""
    curve_profile_id: str
    grading_aure_stage: str = "CURVED"
    curve_shift_aure: float = 20.3
    grd_aure_curve__tags: List[str] = field(default_factory=lambda: ["GRD", "aure", "curve_profile"])
    grd_aure_curve__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_curve_profile_score_aure(self, weight: float = 1.17) -> float:
        """Evaluate aure weighted curve_shift score for CurveProfile."""
        grd_aure_curve__raw = (self.curve_shift_aure * weight) + 3.3
        grd_aure_curve__clamped = max(17.0, min(184.0, grd_aure_curve__raw))
        return round(grd_aure_curve__clamped, 4)

    def validate_curve_profile_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify CurveProfile audit_recorder invariants and curve_shift bounds [17.0, 184.0]."""
        grd_aure_curve__issues: List[str] = []
        if not self.curve_profile_id:
            grd_aure_curve__issues.append("GRD-aure-02: missing curve_profile_id")
        if self.curve_shift_aure < 17.0 or self.curve_shift_aure > 184.0:
            grd_aure_curve__issues.append(f"GRD-aure-02: curve_shift={self.curve_shift_aure} outside [17.0, 184.0]")
        if self.grading_aure_stage not in GRD_AUDIT_RECORDER_STATES:
            grd_aure_curve__issues.append(f"GRD-aure-02: invalid stage {self.grading_aure_stage}")
        return len(grd_aure_curve__issues) == 0, grd_aure_curve__issues


class GradingAuditRecorderCurveProfileProcessor:
    """Cryptographic Audit Recorder processor for CurveProfile within Grading (GRD)."""

    GRD_CURVE_PROFILE_LIMIT = 184
    GRD_CURVE_PROFILE_FACTOR = 1.17

    def __init__(self):
        self._grd_aure_curve__registry: Dict[str, GradingAuditRecorderCurveProfileRecord] = {}
        self._grd_aure_curve__audit: List[str] = []

    def upsert_curve_profile_aure(self, rec_id: str, value: float, stage: str = "CURVED") -> GradingAuditRecorderCurveProfileRecord:
        """Create or update CurveProfile record with curve_shift in audit_recorder."""
        grd_aure_curve__rec = GradingAuditRecorderCurveProfileRecord(
            curve_profile_id=rec_id,
            grading_aure_stage=stage,
            curve_shift_aure=float(value),
        )
        self._grd_aure_curve__registry[rec_id] = grd_aure_curve__rec
        self._grd_aure_curve__audit.append(f"GRD:aure:CurveProfile:{rec_id}={value:.2f}")
        return grd_aure_curve__rec

    def entropy_curve_profile_buckets(self, grd_aure_curve__points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for CurveProfile."""
        if not grd_aure_curve__points:
            return {"entity": "CurveProfile", "mode": "entropy_aure", "entropy": 0.0, "bins": bins}
        grd_aure_curve__lo, grd_aure_curve__hi = min(grd_aure_curve__points), max(grd_aure_curve__points)
        grd_aure_curve__span = (grd_aure_curve__hi - grd_aure_curve__lo) or 1.0
        grd_aure_curve__hist = [0] * bins
        for grd_aure_curve__p in grd_aure_curve__points:
            grd_aure_curve__bi = min(bins - 1, int(((grd_aure_curve__p - grd_aure_curve__lo) / grd_aure_curve__span) * bins))
            grd_aure_curve__hist[grd_aure_curve__bi] += 1
        grd_aure_curve__tot = float(len(grd_aure_curve__points))
        grd_aure_curve__ent = -sum((c / grd_aure_curve__tot) * math.log2(c / grd_aure_curve__tot) for c in grd_aure_curve__hist if c > 0)
        return {
            "entity": "CurveProfile",
            "bins": grd_aure_curve__hist,
            "entropy": round(grd_aure_curve__ent, 4),
        }

    def filter_curve_profile_above_aure(self, min_curve_shift: float = 20.5) -> List[GradingAuditRecorderCurveProfileRecord]:
        """Return CurveProfile records in audit_recorder where curve_shift_aure >= threshold."""
        return [r for r in self._grd_aure_curve__registry.values() if r.curve_shift_aure >= min_curve_shift]

    def export_curve_profile_snapshot_aure(self) -> str:
        """Serialize CurveProfile audit_recorder registry state as JSON snapshot."""
        grd_aure_curve__rows = [
            {
                "id": r.curve_profile_id,
                "stage": r.grading_aure_stage,
                "curve_shift": r.curve_shift_aure,
                "score": r.compute_curve_profile_score_aure(),
            }
            for r in self._grd_aure_curve__registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "audit_recorder", "entity": "CurveProfile", "rows": grd_aure_curve__rows}, indent=2)

@dataclass
class GradingAuditRecorderGpaLedgerRecord:
    """Cryptographic Audit Recorder record for GpaLedger in Grading (GRD)."""
    gpa_ledger_id: str
    grading_aure_stage: str = "APPEALED"
    gpa_points_aure: float = 3.6
    grd_aure_gpa_le_tags: List[str] = field(default_factory=lambda: ["GRD", "aure", "gpa_ledger"])
    grd_aure_gpa_le_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_gpa_ledger_score_aure(self, weight: float = 1.34) -> float:
        """Evaluate aure weighted gpa_points score for GpaLedger."""
        grd_aure_gpa_le_raw = (self.gpa_points_aure * weight) + 0.6
        grd_aure_gpa_le_clamped = max(3.0, min(63.0, grd_aure_gpa_le_raw))
        return round(grd_aure_gpa_le_clamped, 4)

    def validate_gpa_ledger_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify GpaLedger audit_recorder invariants and gpa_points bounds [3.0, 63.0]."""
        grd_aure_gpa_le_issues: List[str] = []
        if not self.gpa_ledger_id:
            grd_aure_gpa_le_issues.append("GRD-aure-03: missing gpa_ledger_id")
        if self.gpa_points_aure < 3.0 or self.gpa_points_aure > 63.0:
            grd_aure_gpa_le_issues.append(f"GRD-aure-03: gpa_points={self.gpa_points_aure} outside [3.0, 63.0]")
        if self.grading_aure_stage not in GRD_AUDIT_RECORDER_STATES:
            grd_aure_gpa_le_issues.append(f"GRD-aure-03: invalid stage {self.grading_aure_stage}")
        return len(grd_aure_gpa_le_issues) == 0, grd_aure_gpa_le_issues


class GradingAuditRecorderGpaLedgerProcessor:
    """Cryptographic Audit Recorder processor for GpaLedger within Grading (GRD)."""

    GRD_GPA_LEDGER_LIMIT = 63
    GRD_GPA_LEDGER_FACTOR = 1.34

    def __init__(self):
        self._grd_aure_gpa_le_registry: Dict[str, GradingAuditRecorderGpaLedgerRecord] = {}
        self._grd_aure_gpa_le_audit: List[str] = []

    def upsert_gpa_ledger_aure(self, rec_id: str, value: float, stage: str = "APPEALED") -> GradingAuditRecorderGpaLedgerRecord:
        """Create or update GpaLedger record with gpa_points in audit_recorder."""
        grd_aure_gpa_le_rec = GradingAuditRecorderGpaLedgerRecord(
            gpa_ledger_id=rec_id,
            grading_aure_stage=stage,
            gpa_points_aure=float(value),
        )
        self._grd_aure_gpa_le_registry[rec_id] = grd_aure_gpa_le_rec
        self._grd_aure_gpa_le_audit.append(f"GRD:aure:GpaLedger:{rec_id}={value:.2f}")
        return grd_aure_gpa_le_rec

    def evaluate_gpa_ledger_cohort(self, grd_aure_gpa_le_samples: List[float]) -> Dict[str, Any]:
        """Compute GpaLedger cohort dispersion and z-score outlier count."""
        if not grd_aure_gpa_le_samples:
            return {"entity": "GpaLedger", "mode": "zscore_aure", "count": 0, "mean": 0.0, "outliers": 0}
        grd_aure_gpa_le_scaled = [round((v * self.GRD_GPA_LEDGER_FACTOR) + 0.6, 4) for v in grd_aure_gpa_le_samples]
        grd_aure_gpa_le_n = len(grd_aure_gpa_le_scaled)
        grd_aure_gpa_le_mean = sum(grd_aure_gpa_le_scaled) / float(grd_aure_gpa_le_n)
        grd_aure_gpa_le_var = sum((x - grd_aure_gpa_le_mean) ** 2 for x in grd_aure_gpa_le_scaled) / float(grd_aure_gpa_le_n)
        grd_aure_gpa_le_std = math.sqrt(grd_aure_gpa_le_var) or 1e-6
        grd_aure_gpa_le_outliers = sum(1 for x in grd_aure_gpa_le_scaled if abs(x - grd_aure_gpa_le_mean) > 2.0 * grd_aure_gpa_le_std)
        return {
            "entity": "GpaLedger",
            "metric": "gpa_points",
            "count": grd_aure_gpa_le_n,
            "mean": round(grd_aure_gpa_le_mean, 4),
            "std_dev": round(grd_aure_gpa_le_std, 4),
            "outliers": grd_aure_gpa_le_outliers,
        }

    def filter_gpa_ledger_above_aure(self, min_gpa_points: float = 10.0) -> List[GradingAuditRecorderGpaLedgerRecord]:
        """Return GpaLedger records in audit_recorder where gpa_points_aure >= threshold."""
        return [r for r in self._grd_aure_gpa_le_registry.values() if r.gpa_points_aure >= min_gpa_points]

    def export_gpa_ledger_snapshot_aure(self) -> str:
        """Serialize GpaLedger audit_recorder registry state as JSON snapshot."""
        grd_aure_gpa_le_rows = [
            {
                "id": r.gpa_ledger_id,
                "stage": r.grading_aure_stage,
                "gpa_points": r.gpa_points_aure,
                "score": r.compute_gpa_ledger_score_aure(),
            }
            for r in self._grd_aure_gpa_le_registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "audit_recorder", "entity": "GpaLedger", "rows": grd_aure_gpa_le_rows}, indent=2)

@dataclass
class GradingAuditRecorderGradeAppealRecord:
    """Cryptographic Audit Recorder record for GradeAppeal in Grading (GRD)."""
    grade_appeal_id: str
    grading_aure_stage: str = "FINALIZED"
    z_score_aure: float = 16.6
    grd_aure_grade__tags: List[str] = field(default_factory=lambda: ["GRD", "aure", "grade_appeal"])
    grd_aure_grade__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_grade_appeal_score_aure(self, weight: float = 1.51) -> float:
        """Evaluate aure weighted z_score score for GradeAppeal."""
        grd_aure_grade__raw = (self.z_score_aure * weight) + 2.6
        grd_aure_grade__clamped = max(14.0, min(92.0, grd_aure_grade__raw))
        return round(grd_aure_grade__clamped, 4)

    def validate_grade_appeal_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify GradeAppeal audit_recorder invariants and z_score bounds [14.0, 92.0]."""
        grd_aure_grade__issues: List[str] = []
        if not self.grade_appeal_id:
            grd_aure_grade__issues.append("GRD-aure-04: missing grade_appeal_id")
        if self.z_score_aure < 14.0 or self.z_score_aure > 92.0:
            grd_aure_grade__issues.append(f"GRD-aure-04: z_score={self.z_score_aure} outside [14.0, 92.0]")
        if self.grading_aure_stage not in GRD_AUDIT_RECORDER_STATES:
            grd_aure_grade__issues.append(f"GRD-aure-04: invalid stage {self.grading_aure_stage}")
        return len(grd_aure_grade__issues) == 0, grd_aure_grade__issues


class GradingAuditRecorderGradeAppealProcessor:
    """Cryptographic Audit Recorder processor for GradeAppeal within Grading (GRD)."""

    GRD_GRADE_APPEAL_LIMIT = 92
    GRD_GRADE_APPEAL_FACTOR = 1.51

    def __init__(self):
        self._grd_aure_grade__registry: Dict[str, GradingAuditRecorderGradeAppealRecord] = {}
        self._grd_aure_grade__audit: List[str] = []

    def upsert_grade_appeal_aure(self, rec_id: str, value: float, stage: str = "FINALIZED") -> GradingAuditRecorderGradeAppealRecord:
        """Create or update GradeAppeal record with z_score in audit_recorder."""
        grd_aure_grade__rec = GradingAuditRecorderGradeAppealRecord(
            grade_appeal_id=rec_id,
            grading_aure_stage=stage,
            z_score_aure=float(value),
        )
        self._grd_aure_grade__registry[rec_id] = grd_aure_grade__rec
        self._grd_aure_grade__audit.append(f"GRD:aure:GradeAppeal:{rec_id}={value:.2f}")
        return grd_aure_grade__rec

    def smooth_grade_appeal_series(self, grd_aure_grade__series: List[float], alpha: float = 0.33) -> Dict[str, Any]:
        """Apply exponential smoothing over GradeAppeal z_score time series."""
        if not grd_aure_grade__series:
            return {"entity": "GradeAppeal", "mode": "ema_aure", "ema": 0.0, "slope": 0.0}
        grd_aure_grade__ema = grd_aure_grade__series[0] * self.GRD_GRADE_APPEAL_FACTOR
        grd_aure_grade__prev = grd_aure_grade__ema
        for grd_aure_grade__pt in grd_aure_grade__series[1:]:
            grd_aure_grade__prev = grd_aure_grade__ema
            grd_aure_grade__adj = (grd_aure_grade__pt * self.GRD_GRADE_APPEAL_FACTOR) + 2.6
            grd_aure_grade__ema = (alpha * grd_aure_grade__adj) + ((1.0 - alpha) * grd_aure_grade__ema)
        return {
            "entity": "GradeAppeal",
            "metric": "z_score",
            "ema": round(grd_aure_grade__ema, 4),
            "slope": round(grd_aure_grade__ema - grd_aure_grade__prev, 4),
        }

    def filter_grade_appeal_above_aure(self, min_z_score: float = 24.5) -> List[GradingAuditRecorderGradeAppealRecord]:
        """Return GradeAppeal records in audit_recorder where z_score_aure >= threshold."""
        return [r for r in self._grd_aure_grade__registry.values() if r.z_score_aure >= min_z_score]

    def export_grade_appeal_snapshot_aure(self) -> str:
        """Serialize GradeAppeal audit_recorder registry state as JSON snapshot."""
        grd_aure_grade__rows = [
            {
                "id": r.grade_appeal_id,
                "stage": r.grading_aure_stage,
                "z_score": r.z_score_aure,
                "score": r.compute_grade_appeal_score_aure(),
            }
            for r in self._grd_aure_grade__registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "audit_recorder", "entity": "GradeAppeal", "rows": grd_aure_grade__rows}, indent=2)

@dataclass
class GradingAuditRecorderScaleBoundaryRecord:
    """Cryptographic Audit Recorder record for ScaleBoundary in Grading (GRD)."""
    scale_boundary_id: str
    grading_aure_stage: str = "COMPUTED"
    weighted_pct_aure: float = 29.6
    grd_aure_scale__tags: List[str] = field(default_factory=lambda: ["GRD", "aure", "scale_boundary"])
    grd_aure_scale__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_scale_boundary_score_aure(self, weight: float = 1.68) -> float:
        """Evaluate aure weighted weighted_pct score for ScaleBoundary."""
        grd_aure_scale__raw = (self.weighted_pct_aure * weight) + 4.6
        grd_aure_scale__clamped = max(25.0, min(121.0, grd_aure_scale__raw))
        return round(grd_aure_scale__clamped, 4)

    def validate_scale_boundary_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify ScaleBoundary audit_recorder invariants and weighted_pct bounds [25.0, 121.0]."""
        grd_aure_scale__issues: List[str] = []
        if not self.scale_boundary_id:
            grd_aure_scale__issues.append("GRD-aure-05: missing scale_boundary_id")
        if self.weighted_pct_aure < 25.0 or self.weighted_pct_aure > 121.0:
            grd_aure_scale__issues.append(f"GRD-aure-05: weighted_pct={self.weighted_pct_aure} outside [25.0, 121.0]")
        if self.grading_aure_stage not in GRD_AUDIT_RECORDER_STATES:
            grd_aure_scale__issues.append(f"GRD-aure-05: invalid stage {self.grading_aure_stage}")
        return len(grd_aure_scale__issues) == 0, grd_aure_scale__issues


class GradingAuditRecorderScaleBoundaryProcessor:
    """Cryptographic Audit Recorder processor for ScaleBoundary within Grading (GRD)."""

    GRD_SCALE_BOUNDARY_LIMIT = 121
    GRD_SCALE_BOUNDARY_FACTOR = 1.68

    def __init__(self):
        self._grd_aure_scale__registry: Dict[str, GradingAuditRecorderScaleBoundaryRecord] = {}
        self._grd_aure_scale__audit: List[str] = []

    def upsert_scale_boundary_aure(self, rec_id: str, value: float, stage: str = "COMPUTED") -> GradingAuditRecorderScaleBoundaryRecord:
        """Create or update ScaleBoundary record with weighted_pct in audit_recorder."""
        grd_aure_scale__rec = GradingAuditRecorderScaleBoundaryRecord(
            scale_boundary_id=rec_id,
            grading_aure_stage=stage,
            weighted_pct_aure=float(value),
        )
        self._grd_aure_scale__registry[rec_id] = grd_aure_scale__rec
        self._grd_aure_scale__audit.append(f"GRD:aure:ScaleBoundary:{rec_id}={value:.2f}")
        return grd_aure_scale__rec

    def quantiles_scale_boundary_band(self, grd_aure_scale__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ScaleBoundary weighted_pct."""
        if not grd_aure_scale__values:
            return {"entity": "ScaleBoundary", "mode": "quantile_aure", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        grd_aure_scale__sorted = sorted(round(v * self.GRD_SCALE_BOUNDARY_FACTOR + 4.6, 4) for v in grd_aure_scale__values)
        grd_aure_scale__k = len(grd_aure_scale__sorted) - 1
        grd_aure_scale__p25 = grd_aure_scale__sorted[int(0.25 * grd_aure_scale__k)]
        grd_aure_scale__p50 = grd_aure_scale__sorted[int(0.50 * grd_aure_scale__k)]
        grd_aure_scale__p90 = grd_aure_scale__sorted[int(0.90 * grd_aure_scale__k)]
        return {
            "entity": "ScaleBoundary",
            "metric": "weighted_pct",
            "p25": grd_aure_scale__p25,
            "p50": grd_aure_scale__p50,
            "p90": grd_aure_scale__p90,
        }

    def filter_scale_boundary_above_aure(self, min_weighted_pct: float = 39.0) -> List[GradingAuditRecorderScaleBoundaryRecord]:
        """Return ScaleBoundary records in audit_recorder where weighted_pct_aure >= threshold."""
        return [r for r in self._grd_aure_scale__registry.values() if r.weighted_pct_aure >= min_weighted_pct]

    def export_scale_boundary_snapshot_aure(self) -> str:
        """Serialize ScaleBoundary audit_recorder registry state as JSON snapshot."""
        grd_aure_scale__rows = [
            {
                "id": r.scale_boundary_id,
                "stage": r.grading_aure_stage,
                "weighted_pct": r.weighted_pct_aure,
                "score": r.compute_scale_boundary_score_aure(),
            }
            for r in self._grd_aure_scale__registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "audit_recorder", "entity": "ScaleBoundary", "rows": grd_aure_scale__rows}, indent=2)

@dataclass
class GradingAuditRecorderFinalTranscriptRecord:
    """Cryptographic Audit Recorder record for FinalTranscript in Grading (GRD)."""
    final_transcript_id: str
    grading_aure_stage: str = "CURVED"
    curve_shift_aure: float = 12.9
    grd_aure_final__tags: List[str] = field(default_factory=lambda: ["GRD", "aure", "final_transcript"])
    grd_aure_final__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_final_transcript_score_aure(self, weight: float = 1.0) -> float:
        """Evaluate aure weighted curve_shift score for FinalTranscript."""
        grd_aure_final__raw = (self.curve_shift_aure * weight) + 1.9
        grd_aure_final__clamped = max(11.0, min(150.0, grd_aure_final__raw))
        return round(grd_aure_final__clamped, 4)

    def validate_final_transcript_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify FinalTranscript audit_recorder invariants and curve_shift bounds [11.0, 150.0]."""
        grd_aure_final__issues: List[str] = []
        if not self.final_transcript_id:
            grd_aure_final__issues.append("GRD-aure-06: missing final_transcript_id")
        if self.curve_shift_aure < 11.0 or self.curve_shift_aure > 150.0:
            grd_aure_final__issues.append(f"GRD-aure-06: curve_shift={self.curve_shift_aure} outside [11.0, 150.0]")
        if self.grading_aure_stage not in GRD_AUDIT_RECORDER_STATES:
            grd_aure_final__issues.append(f"GRD-aure-06: invalid stage {self.grading_aure_stage}")
        return len(grd_aure_final__issues) == 0, grd_aure_final__issues


class GradingAuditRecorderFinalTranscriptProcessor:
    """Cryptographic Audit Recorder processor for FinalTranscript within Grading (GRD)."""

    GRD_FINAL_TRANSCRIPT_LIMIT = 150
    GRD_FINAL_TRANSCRIPT_FACTOR = 1.0

    def __init__(self):
        self._grd_aure_final__registry: Dict[str, GradingAuditRecorderFinalTranscriptRecord] = {}
        self._grd_aure_final__audit: List[str] = []

    def upsert_final_transcript_aure(self, rec_id: str, value: float, stage: str = "CURVED") -> GradingAuditRecorderFinalTranscriptRecord:
        """Create or update FinalTranscript record with curve_shift in audit_recorder."""
        grd_aure_final__rec = GradingAuditRecorderFinalTranscriptRecord(
            final_transcript_id=rec_id,
            grading_aure_stage=stage,
            curve_shift_aure=float(value),
        )
        self._grd_aure_final__registry[rec_id] = grd_aure_final__rec
        self._grd_aure_final__audit.append(f"GRD:aure:FinalTranscript:{rec_id}={value:.2f}")
        return grd_aure_final__rec

    def audit_final_transcript_drift(self, grd_aure_final__obs: List[float]) -> Dict[str, Any]:
        """Evaluate FinalTranscript threshold drift and integrity digest."""
        grd_aure_final__breaches = [x for x in grd_aure_final__obs if x < 11.0 or x > 150.0]
        grd_aure_final__digest_src = f"GRD:aure:FinalTranscript:{len(grd_aure_final__obs)}:{len(grd_aure_final__breaches)}"
        grd_aure_final__digest = hashlib.sha256(grd_aure_final__digest_src.encode("utf-8")).hexdigest()[:16]
        grd_aure_final__ratio = round(len(grd_aure_final__breaches) / float(len(grd_aure_final__obs)), 4) if grd_aure_final__obs else 0.0
        return {
            "entity": "FinalTranscript",
            "total": len(grd_aure_final__obs),
            "breaches": len(grd_aure_final__breaches),
            "breach_ratio": grd_aure_final__ratio,
            "digest": grd_aure_final__digest,
        }

    def filter_final_transcript_above_aure(self, min_curve_shift: float = 28.5) -> List[GradingAuditRecorderFinalTranscriptRecord]:
        """Return FinalTranscript records in audit_recorder where curve_shift_aure >= threshold."""
        return [r for r in self._grd_aure_final__registry.values() if r.curve_shift_aure >= min_curve_shift]

    def export_final_transcript_snapshot_aure(self) -> str:
        """Serialize FinalTranscript audit_recorder registry state as JSON snapshot."""
        grd_aure_final__rows = [
            {
                "id": r.final_transcript_id,
                "stage": r.grading_aure_stage,
                "curve_shift": r.curve_shift_aure,
                "score": r.compute_final_transcript_score_aure(),
            }
            for r in self._grd_aure_final__registry.values()
        ]
        return json.dumps({"domain": "grading", "module": "audit_recorder", "entity": "FinalTranscript", "rows": grd_aure_final__rows}, indent=2)
