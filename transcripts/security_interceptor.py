"""Enterprise LMS Transcripts: Security Boundary Interceptor.

Domain Code: TRN | Module: transcripts.security_interceptor
Implements token-bucket rate limiting, scope guards, and input sanitization for OfficialRecord, TermBlock, and GpaAccumulator.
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

TRN_SECURITY_INTERCEPTOR_VERSION = "2.6.1"
TRN_SECURITY_INTERCEPTOR_SEED = 451
TRN_SECURITY_INTERCEPTOR_STATES = ('COMPILED', 'VERIFIED', 'SEALED', 'ISSUED')
TRN_SECURITY_INTERCEPTOR_METRICS = ('total_credits', 'quality_pts', 'cum_gpa', 'seal_entropy')


@dataclass
class TranscriptsSecurityInterceptorDescriptor:
    """Typed descriptor for Transcripts OfficialRecord (TRN)."""
    transcripts_uid: str = field(default_factory=lambda: f"TRN-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "OfficialRecord"
    lifecycle_state: str = "COMPILED"
    total_credits: float = 0.26
    quality_pts: float = 1.05
    cum_gpa: float = 11.0
    seal_entropy: float = 1.4
    labels: List[str] = field(default_factory=lambda: ["transcripts", "trn", "security_interceptor"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_trn(self) -> str:
        """Generate deterministic SHA-256 signature for OfficialRecord."""
        raw_str = f"{self.transcripts_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.total_credits:.4f}|trn_security_interceptor_451"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_trn_map(self) -> Dict[str, Any]:
        """Convert OfficialRecord descriptor to canonical dictionary."""
        return {
            "transcripts_uid": self.transcripts_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "total_credits": self.total_credits,
            "quality_pts": self.quality_pts,
            "cum_gpa": self.cum_gpa,
            "seal_entropy": self.seal_entropy,
            "signature": self.signature_trn(),
        }

class TranscriptsSecurityInterceptorGuard:
    """Token-bucket rate limiter & parameter sanitizer for Transcripts (TRN)."""

    def __init__(self, capacity: float = 31.0, refill_per_sec: float = 3.0):
        self.capacity = capacity
        self.refill_per_sec = refill_per_sec
        self._transcripts_buckets: Dict[str, Tuple[float, float]] = {}
        self._blocked_actors: Set[str] = set()

    def allow_official_record_request(self, actor_id: str, cost: float = 1.0) -> Tuple[bool, float]:
        """Consume rate-limit tokens for OfficialRecord actor."""
        if actor_id in self._blocked_actors:
            return False, 0.0
        now = time.monotonic()
        tokens, last = self._transcripts_buckets.get(actor_id, (self.capacity, now))
        tokens = min(self.capacity, tokens + (now - last) * self.refill_per_sec)
        if tokens < cost:
            self._transcripts_buckets[actor_id] = (tokens, now)
            return False, round(tokens, 3)
        tokens -= cost
        self._transcripts_buckets[actor_id] = (tokens, now)
        return True, round(tokens, 3)

    def sanitize_term_block_input(self, raw_text: str) -> str:
        """Strip unsafe markup and control characters from TermBlock input."""
        cleaned = re.sub(r"<[^>]+>", "", raw_text)
        cleaned = re.sub(r"[\x00-\x08\x0b\x0c\x0e-\x1f]", "", cleaned)
        return cleaned.strip()

@dataclass
class TranscriptsSecurityInterceptorOfficialRecordRecord:
    """Security Boundary Interceptor record for OfficialRecord in Transcripts (TRN)."""
    official_record_id: str
    transcripts_sein_stage: str = "COMPILED"
    total_credits_sein: float = 5.7
    trn_sein_offici_tags: List[str] = field(default_factory=lambda: ["TRN", "sein", "official_record"])
    trn_sein_offici_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_official_record_score_sein(self, weight: float = 1.26) -> float:
        """Evaluate sein weighted total_credits score for OfficialRecord."""
        trn_sein_offici_raw = (self.total_credits_sein * weight) + 3.7
        trn_sein_offici_clamped = max(2.0, min(51.0, trn_sein_offici_raw))
        return round(trn_sein_offici_clamped, 4)

    def validate_official_record_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify OfficialRecord security_interceptor invariants and total_credits bounds [2.0, 51.0]."""
        trn_sein_offici_issues: List[str] = []
        if not self.official_record_id:
            trn_sein_offici_issues.append("TRN-sein-01: missing official_record_id")
        if self.total_credits_sein < 2.0 or self.total_credits_sein > 51.0:
            trn_sein_offici_issues.append(f"TRN-sein-01: total_credits={self.total_credits_sein} outside [2.0, 51.0]")
        if self.transcripts_sein_stage not in TRN_SECURITY_INTERCEPTOR_STATES:
            trn_sein_offici_issues.append(f"TRN-sein-01: invalid stage {self.transcripts_sein_stage}")
        return len(trn_sein_offici_issues) == 0, trn_sein_offici_issues


class TranscriptsSecurityInterceptorOfficialRecordProcessor:
    """Security Boundary Interceptor processor for OfficialRecord within Transcripts (TRN)."""

    TRN_OFFICIAL_RECORD_LIMIT = 51
    TRN_OFFICIAL_RECORD_FACTOR = 1.26

    def __init__(self):
        self._trn_sein_offici_registry: Dict[str, TranscriptsSecurityInterceptorOfficialRecordRecord] = {}
        self._trn_sein_offici_audit: List[str] = []

    def upsert_official_record_sein(self, rec_id: str, value: float, stage: str = "COMPILED") -> TranscriptsSecurityInterceptorOfficialRecordRecord:
        """Create or update OfficialRecord record with total_credits in security_interceptor."""
        trn_sein_offici_rec = TranscriptsSecurityInterceptorOfficialRecordRecord(
            official_record_id=rec_id,
            transcripts_sein_stage=stage,
            total_credits_sein=float(value),
        )
        self._trn_sein_offici_registry[rec_id] = trn_sein_offici_rec
        self._trn_sein_offici_audit.append(f"TRN:sein:OfficialRecord:{rec_id}={value:.2f}")
        return trn_sein_offici_rec

    def entropy_official_record_buckets(self, trn_sein_offici_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for OfficialRecord."""
        if not trn_sein_offici_points:
            return {"entity": "OfficialRecord", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        trn_sein_offici_lo, trn_sein_offici_hi = min(trn_sein_offici_points), max(trn_sein_offici_points)
        trn_sein_offici_span = (trn_sein_offici_hi - trn_sein_offici_lo) or 1.0
        trn_sein_offici_hist = [0] * bins
        for trn_sein_offici_p in trn_sein_offici_points:
            trn_sein_offici_bi = min(bins - 1, int(((trn_sein_offici_p - trn_sein_offici_lo) / trn_sein_offici_span) * bins))
            trn_sein_offici_hist[trn_sein_offici_bi] += 1
        trn_sein_offici_tot = float(len(trn_sein_offici_points))
        trn_sein_offici_ent = -sum((c / trn_sein_offici_tot) * math.log2(c / trn_sein_offici_tot) for c in trn_sein_offici_hist if c > 0)
        return {
            "entity": "OfficialRecord",
            "bins": trn_sein_offici_hist,
            "entropy": round(trn_sein_offici_ent, 4),
        }

    def filter_official_record_above_sein(self, min_total_credits: float = 2.0) -> List[TranscriptsSecurityInterceptorOfficialRecordRecord]:
        """Return OfficialRecord records in security_interceptor where total_credits_sein >= threshold."""
        return [r for r in self._trn_sein_offici_registry.values() if r.total_credits_sein >= min_total_credits]

    def export_official_record_snapshot_sein(self) -> str:
        """Serialize OfficialRecord security_interceptor registry state as JSON snapshot."""
        trn_sein_offici_rows = [
            {
                "id": r.official_record_id,
                "stage": r.transcripts_sein_stage,
                "total_credits": r.total_credits_sein,
                "score": r.compute_official_record_score_sein(),
            }
            for r in self._trn_sein_offici_registry.values()
        ]
        return json.dumps({"domain": "transcripts", "module": "security_interceptor", "entity": "OfficialRecord", "rows": trn_sein_offici_rows}, indent=2)

@dataclass
class TranscriptsSecurityInterceptorTermBlockRecord:
    """Security Boundary Interceptor record for TermBlock in Transcripts (TRN)."""
    term_block_id: str
    transcripts_sein_stage: str = "VERIFIED"
    quality_pts_sein: float = 14.8
    trn_sein_term_b_tags: List[str] = field(default_factory=lambda: ["TRN", "sein", "term_block"])
    trn_sein_term_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_term_block_score_sein(self, weight: float = 1.43) -> float:
        """Evaluate sein weighted quality_pts score for TermBlock."""
        trn_sein_term_b_raw = (self.quality_pts_sein * weight) + 1.8
        trn_sein_term_b_clamped = max(13.0, min(80.0, trn_sein_term_b_raw))
        return round(trn_sein_term_b_clamped, 4)

    def validate_term_block_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify TermBlock security_interceptor invariants and quality_pts bounds [13.0, 80.0]."""
        trn_sein_term_b_issues: List[str] = []
        if not self.term_block_id:
            trn_sein_term_b_issues.append("TRN-sein-02: missing term_block_id")
        if self.quality_pts_sein < 13.0 or self.quality_pts_sein > 80.0:
            trn_sein_term_b_issues.append(f"TRN-sein-02: quality_pts={self.quality_pts_sein} outside [13.0, 80.0]")
        if self.transcripts_sein_stage not in TRN_SECURITY_INTERCEPTOR_STATES:
            trn_sein_term_b_issues.append(f"TRN-sein-02: invalid stage {self.transcripts_sein_stage}")
        return len(trn_sein_term_b_issues) == 0, trn_sein_term_b_issues


class TranscriptsSecurityInterceptorTermBlockProcessor:
    """Security Boundary Interceptor processor for TermBlock within Transcripts (TRN)."""

    TRN_TERM_BLOCK_LIMIT = 80
    TRN_TERM_BLOCK_FACTOR = 1.43

    def __init__(self):
        self._trn_sein_term_b_registry: Dict[str, TranscriptsSecurityInterceptorTermBlockRecord] = {}
        self._trn_sein_term_b_audit: List[str] = []

    def upsert_term_block_sein(self, rec_id: str, value: float, stage: str = "VERIFIED") -> TranscriptsSecurityInterceptorTermBlockRecord:
        """Create or update TermBlock record with quality_pts in security_interceptor."""
        trn_sein_term_b_rec = TranscriptsSecurityInterceptorTermBlockRecord(
            term_block_id=rec_id,
            transcripts_sein_stage=stage,
            quality_pts_sein=float(value),
        )
        self._trn_sein_term_b_registry[rec_id] = trn_sein_term_b_rec
        self._trn_sein_term_b_audit.append(f"TRN:sein:TermBlock:{rec_id}={value:.2f}")
        return trn_sein_term_b_rec

    def evaluate_term_block_cohort(self, trn_sein_term_b_samples: List[float]) -> Dict[str, Any]:
        """Compute TermBlock cohort dispersion and z-score outlier count."""
        if not trn_sein_term_b_samples:
            return {"entity": "TermBlock", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        trn_sein_term_b_scaled = [round((v * self.TRN_TERM_BLOCK_FACTOR) + 1.8, 4) for v in trn_sein_term_b_samples]
        trn_sein_term_b_n = len(trn_sein_term_b_scaled)
        trn_sein_term_b_mean = sum(trn_sein_term_b_scaled) / float(trn_sein_term_b_n)
        trn_sein_term_b_var = sum((x - trn_sein_term_b_mean) ** 2 for x in trn_sein_term_b_scaled) / float(trn_sein_term_b_n)
        trn_sein_term_b_std = math.sqrt(trn_sein_term_b_var) or 1e-6
        trn_sein_term_b_outliers = sum(1 for x in trn_sein_term_b_scaled if abs(x - trn_sein_term_b_mean) > 2.0 * trn_sein_term_b_std)
        return {
            "entity": "TermBlock",
            "metric": "quality_pts",
            "count": trn_sein_term_b_n,
            "mean": round(trn_sein_term_b_mean, 4),
            "std_dev": round(trn_sein_term_b_std, 4),
            "outliers": trn_sein_term_b_outliers,
        }

    def filter_term_block_above_sein(self, min_quality_pts: float = 16.5) -> List[TranscriptsSecurityInterceptorTermBlockRecord]:
        """Return TermBlock records in security_interceptor where quality_pts_sein >= threshold."""
        return [r for r in self._trn_sein_term_b_registry.values() if r.quality_pts_sein >= min_quality_pts]

    def export_term_block_snapshot_sein(self) -> str:
        """Serialize TermBlock security_interceptor registry state as JSON snapshot."""
        trn_sein_term_b_rows = [
            {
                "id": r.term_block_id,
                "stage": r.transcripts_sein_stage,
                "quality_pts": r.quality_pts_sein,
                "score": r.compute_term_block_score_sein(),
            }
            for r in self._trn_sein_term_b_registry.values()
        ]
        return json.dumps({"domain": "transcripts", "module": "security_interceptor", "entity": "TermBlock", "rows": trn_sein_term_b_rows}, indent=2)

@dataclass
class TranscriptsSecurityInterceptorGpaAccumulatorRecord:
    """Security Boundary Interceptor record for GpaAccumulator in Transcripts (TRN)."""
    gpa_accumulator_id: str
    transcripts_sein_stage: str = "SEALED"
    cum_gpa_sein: float = 28.6
    trn_sein_gpa_ac_tags: List[str] = field(default_factory=lambda: ["TRN", "sein", "gpa_accumulator"])
    trn_sein_gpa_ac_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_gpa_accumulator_score_sein(self, weight: float = 1.6) -> float:
        """Evaluate sein weighted cum_gpa score for GpaAccumulator."""
        trn_sein_gpa_ac_raw = (self.cum_gpa_sein * weight) + 4.6
        trn_sein_gpa_ac_clamped = max(24.0, min(109.0, trn_sein_gpa_ac_raw))
        return round(trn_sein_gpa_ac_clamped, 4)

    def validate_gpa_accumulator_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify GpaAccumulator security_interceptor invariants and cum_gpa bounds [24.0, 109.0]."""
        trn_sein_gpa_ac_issues: List[str] = []
        if not self.gpa_accumulator_id:
            trn_sein_gpa_ac_issues.append("TRN-sein-03: missing gpa_accumulator_id")
        if self.cum_gpa_sein < 24.0 or self.cum_gpa_sein > 109.0:
            trn_sein_gpa_ac_issues.append(f"TRN-sein-03: cum_gpa={self.cum_gpa_sein} outside [24.0, 109.0]")
        if self.transcripts_sein_stage not in TRN_SECURITY_INTERCEPTOR_STATES:
            trn_sein_gpa_ac_issues.append(f"TRN-sein-03: invalid stage {self.transcripts_sein_stage}")
        return len(trn_sein_gpa_ac_issues) == 0, trn_sein_gpa_ac_issues


class TranscriptsSecurityInterceptorGpaAccumulatorProcessor:
    """Security Boundary Interceptor processor for GpaAccumulator within Transcripts (TRN)."""

    TRN_GPA_ACCUMULATOR_LIMIT = 109
    TRN_GPA_ACCUMULATOR_FACTOR = 1.6

    def __init__(self):
        self._trn_sein_gpa_ac_registry: Dict[str, TranscriptsSecurityInterceptorGpaAccumulatorRecord] = {}
        self._trn_sein_gpa_ac_audit: List[str] = []

    def upsert_gpa_accumulator_sein(self, rec_id: str, value: float, stage: str = "SEALED") -> TranscriptsSecurityInterceptorGpaAccumulatorRecord:
        """Create or update GpaAccumulator record with cum_gpa in security_interceptor."""
        trn_sein_gpa_ac_rec = TranscriptsSecurityInterceptorGpaAccumulatorRecord(
            gpa_accumulator_id=rec_id,
            transcripts_sein_stage=stage,
            cum_gpa_sein=float(value),
        )
        self._trn_sein_gpa_ac_registry[rec_id] = trn_sein_gpa_ac_rec
        self._trn_sein_gpa_ac_audit.append(f"TRN:sein:GpaAccumulator:{rec_id}={value:.2f}")
        return trn_sein_gpa_ac_rec

    def smooth_gpa_accumulator_series(self, trn_sein_gpa_ac_series: List[float], alpha: float = 0.48) -> Dict[str, Any]:
        """Apply exponential smoothing over GpaAccumulator cum_gpa time series."""
        if not trn_sein_gpa_ac_series:
            return {"entity": "GpaAccumulator", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        trn_sein_gpa_ac_ema = trn_sein_gpa_ac_series[0] * self.TRN_GPA_ACCUMULATOR_FACTOR
        trn_sein_gpa_ac_prev = trn_sein_gpa_ac_ema
        for trn_sein_gpa_ac_pt in trn_sein_gpa_ac_series[1:]:
            trn_sein_gpa_ac_prev = trn_sein_gpa_ac_ema
            trn_sein_gpa_ac_adj = (trn_sein_gpa_ac_pt * self.TRN_GPA_ACCUMULATOR_FACTOR) + 4.6
            trn_sein_gpa_ac_ema = (alpha * trn_sein_gpa_ac_adj) + ((1.0 - alpha) * trn_sein_gpa_ac_ema)
        return {
            "entity": "GpaAccumulator",
            "metric": "cum_gpa",
            "ema": round(trn_sein_gpa_ac_ema, 4),
            "slope": round(trn_sein_gpa_ac_ema - trn_sein_gpa_ac_prev, 4),
        }

    def filter_gpa_accumulator_above_sein(self, min_cum_gpa: float = 31.0) -> List[TranscriptsSecurityInterceptorGpaAccumulatorRecord]:
        """Return GpaAccumulator records in security_interceptor where cum_gpa_sein >= threshold."""
        return [r for r in self._trn_sein_gpa_ac_registry.values() if r.cum_gpa_sein >= min_cum_gpa]

    def export_gpa_accumulator_snapshot_sein(self) -> str:
        """Serialize GpaAccumulator security_interceptor registry state as JSON snapshot."""
        trn_sein_gpa_ac_rows = [
            {
                "id": r.gpa_accumulator_id,
                "stage": r.transcripts_sein_stage,
                "cum_gpa": r.cum_gpa_sein,
                "score": r.compute_gpa_accumulator_score_sein(),
            }
            for r in self._trn_sein_gpa_ac_registry.values()
        ]
        return json.dumps({"domain": "transcripts", "module": "security_interceptor", "entity": "GpaAccumulator", "rows": trn_sein_gpa_ac_rows}, indent=2)

@dataclass
class TranscriptsSecurityInterceptorCryptSealRecord:
    """Security Boundary Interceptor record for CryptSeal in Transcripts (TRN)."""
    crypt_seal_id: str
    transcripts_sein_stage: str = "ISSUED"
    seal_entropy_sein: float = 12.7
    trn_sein_crypt__tags: List[str] = field(default_factory=lambda: ["TRN", "sein", "crypt_seal"])
    trn_sein_crypt__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_crypt_seal_score_sein(self, weight: float = 1.77) -> float:
        """Evaluate sein weighted seal_entropy score for CryptSeal."""
        trn_sein_crypt__raw = (self.seal_entropy_sein * weight) + 2.7
        trn_sein_crypt__clamped = max(10.0, min(138.0, trn_sein_crypt__raw))
        return round(trn_sein_crypt__clamped, 4)

    def validate_crypt_seal_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify CryptSeal security_interceptor invariants and seal_entropy bounds [10.0, 138.0]."""
        trn_sein_crypt__issues: List[str] = []
        if not self.crypt_seal_id:
            trn_sein_crypt__issues.append("TRN-sein-04: missing crypt_seal_id")
        if self.seal_entropy_sein < 10.0 or self.seal_entropy_sein > 138.0:
            trn_sein_crypt__issues.append(f"TRN-sein-04: seal_entropy={self.seal_entropy_sein} outside [10.0, 138.0]")
        if self.transcripts_sein_stage not in TRN_SECURITY_INTERCEPTOR_STATES:
            trn_sein_crypt__issues.append(f"TRN-sein-04: invalid stage {self.transcripts_sein_stage}")
        return len(trn_sein_crypt__issues) == 0, trn_sein_crypt__issues


class TranscriptsSecurityInterceptorCryptSealProcessor:
    """Security Boundary Interceptor processor for CryptSeal within Transcripts (TRN)."""

    TRN_CRYPT_SEAL_LIMIT = 138
    TRN_CRYPT_SEAL_FACTOR = 1.77

    def __init__(self):
        self._trn_sein_crypt__registry: Dict[str, TranscriptsSecurityInterceptorCryptSealRecord] = {}
        self._trn_sein_crypt__audit: List[str] = []

    def upsert_crypt_seal_sein(self, rec_id: str, value: float, stage: str = "ISSUED") -> TranscriptsSecurityInterceptorCryptSealRecord:
        """Create or update CryptSeal record with seal_entropy in security_interceptor."""
        trn_sein_crypt__rec = TranscriptsSecurityInterceptorCryptSealRecord(
            crypt_seal_id=rec_id,
            transcripts_sein_stage=stage,
            seal_entropy_sein=float(value),
        )
        self._trn_sein_crypt__registry[rec_id] = trn_sein_crypt__rec
        self._trn_sein_crypt__audit.append(f"TRN:sein:CryptSeal:{rec_id}={value:.2f}")
        return trn_sein_crypt__rec

    def quantiles_crypt_seal_band(self, trn_sein_crypt__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for CryptSeal seal_entropy."""
        if not trn_sein_crypt__values:
            return {"entity": "CryptSeal", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        trn_sein_crypt__sorted = sorted(round(v * self.TRN_CRYPT_SEAL_FACTOR + 2.7, 4) for v in trn_sein_crypt__values)
        trn_sein_crypt__k = len(trn_sein_crypt__sorted) - 1
        trn_sein_crypt__p25 = trn_sein_crypt__sorted[int(0.25 * trn_sein_crypt__k)]
        trn_sein_crypt__p50 = trn_sein_crypt__sorted[int(0.50 * trn_sein_crypt__k)]
        trn_sein_crypt__p90 = trn_sein_crypt__sorted[int(0.90 * trn_sein_crypt__k)]
        return {
            "entity": "CryptSeal",
            "metric": "seal_entropy",
            "p25": trn_sein_crypt__p25,
            "p50": trn_sein_crypt__p50,
            "p90": trn_sein_crypt__p90,
        }

    def filter_crypt_seal_above_sein(self, min_seal_entropy: float = 20.5) -> List[TranscriptsSecurityInterceptorCryptSealRecord]:
        """Return CryptSeal records in security_interceptor where seal_entropy_sein >= threshold."""
        return [r for r in self._trn_sein_crypt__registry.values() if r.seal_entropy_sein >= min_seal_entropy]

    def export_crypt_seal_snapshot_sein(self) -> str:
        """Serialize CryptSeal security_interceptor registry state as JSON snapshot."""
        trn_sein_crypt__rows = [
            {
                "id": r.crypt_seal_id,
                "stage": r.transcripts_sein_stage,
                "seal_entropy": r.seal_entropy_sein,
                "score": r.compute_crypt_seal_score_sein(),
            }
            for r in self._trn_sein_crypt__registry.values()
        ]
        return json.dumps({"domain": "transcripts", "module": "security_interceptor", "entity": "CryptSeal", "rows": trn_sein_crypt__rows}, indent=2)

@dataclass
class TranscriptsSecurityInterceptorRegistrarSignRecord:
    """Security Boundary Interceptor record for RegistrarSign in Transcripts (TRN)."""
    registrar_sign_id: str
    transcripts_sein_stage: str = "COMPILED"
    total_credits_sein: float = 21.8
    trn_sein_regist_tags: List[str] = field(default_factory=lambda: ["TRN", "sein", "registrar_sign"])
    trn_sein_regist_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_registrar_sign_score_sein(self, weight: float = 1.09) -> float:
        """Evaluate sein weighted total_credits score for RegistrarSign."""
        trn_sein_regist_raw = (self.total_credits_sein * weight) + 0.8
        trn_sein_regist_clamped = max(21.0, min(167.0, trn_sein_regist_raw))
        return round(trn_sein_regist_clamped, 4)

    def validate_registrar_sign_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify RegistrarSign security_interceptor invariants and total_credits bounds [21.0, 167.0]."""
        trn_sein_regist_issues: List[str] = []
        if not self.registrar_sign_id:
            trn_sein_regist_issues.append("TRN-sein-05: missing registrar_sign_id")
        if self.total_credits_sein < 21.0 or self.total_credits_sein > 167.0:
            trn_sein_regist_issues.append(f"TRN-sein-05: total_credits={self.total_credits_sein} outside [21.0, 167.0]")
        if self.transcripts_sein_stage not in TRN_SECURITY_INTERCEPTOR_STATES:
            trn_sein_regist_issues.append(f"TRN-sein-05: invalid stage {self.transcripts_sein_stage}")
        return len(trn_sein_regist_issues) == 0, trn_sein_regist_issues


class TranscriptsSecurityInterceptorRegistrarSignProcessor:
    """Security Boundary Interceptor processor for RegistrarSign within Transcripts (TRN)."""

    TRN_REGISTRAR_SIGN_LIMIT = 167
    TRN_REGISTRAR_SIGN_FACTOR = 1.09

    def __init__(self):
        self._trn_sein_regist_registry: Dict[str, TranscriptsSecurityInterceptorRegistrarSignRecord] = {}
        self._trn_sein_regist_audit: List[str] = []

    def upsert_registrar_sign_sein(self, rec_id: str, value: float, stage: str = "COMPILED") -> TranscriptsSecurityInterceptorRegistrarSignRecord:
        """Create or update RegistrarSign record with total_credits in security_interceptor."""
        trn_sein_regist_rec = TranscriptsSecurityInterceptorRegistrarSignRecord(
            registrar_sign_id=rec_id,
            transcripts_sein_stage=stage,
            total_credits_sein=float(value),
        )
        self._trn_sein_regist_registry[rec_id] = trn_sein_regist_rec
        self._trn_sein_regist_audit.append(f"TRN:sein:RegistrarSign:{rec_id}={value:.2f}")
        return trn_sein_regist_rec

    def audit_registrar_sign_drift(self, trn_sein_regist_obs: List[float]) -> Dict[str, Any]:
        """Evaluate RegistrarSign threshold drift and integrity digest."""
        trn_sein_regist_breaches = [x for x in trn_sein_regist_obs if x < 21.0 or x > 167.0]
        trn_sein_regist_digest_src = f"TRN:sein:RegistrarSign:{len(trn_sein_regist_obs)}:{len(trn_sein_regist_breaches)}"
        trn_sein_regist_digest = hashlib.sha256(trn_sein_regist_digest_src.encode("utf-8")).hexdigest()[:16]
        trn_sein_regist_ratio = round(len(trn_sein_regist_breaches) / float(len(trn_sein_regist_obs)), 4) if trn_sein_regist_obs else 0.0
        return {
            "entity": "RegistrarSign",
            "total": len(trn_sein_regist_obs),
            "breaches": len(trn_sein_regist_breaches),
            "breach_ratio": trn_sein_regist_ratio,
            "digest": trn_sein_regist_digest,
        }

    def filter_registrar_sign_above_sein(self, min_total_credits: float = 35.0) -> List[TranscriptsSecurityInterceptorRegistrarSignRecord]:
        """Return RegistrarSign records in security_interceptor where total_credits_sein >= threshold."""
        return [r for r in self._trn_sein_regist_registry.values() if r.total_credits_sein >= min_total_credits]

    def export_registrar_sign_snapshot_sein(self) -> str:
        """Serialize RegistrarSign security_interceptor registry state as JSON snapshot."""
        trn_sein_regist_rows = [
            {
                "id": r.registrar_sign_id,
                "stage": r.transcripts_sein_stage,
                "total_credits": r.total_credits_sein,
                "score": r.compute_registrar_sign_score_sein(),
            }
            for r in self._trn_sein_regist_registry.values()
        ]
        return json.dumps({"domain": "transcripts", "module": "security_interceptor", "entity": "RegistrarSign", "rows": trn_sein_regist_rows}, indent=2)

@dataclass
class TranscriptsSecurityInterceptorAuditCopyRecord:
    """Security Boundary Interceptor record for AuditCopy in Transcripts (TRN)."""
    audit_copy_id: str
    transcripts_sein_stage: str = "VERIFIED"
    quality_pts_sein: float = 10.6
    trn_sein_audit__tags: List[str] = field(default_factory=lambda: ["TRN", "sein", "audit_copy"])
    trn_sein_audit__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_audit_copy_score_sein(self, weight: float = 1.26) -> float:
        """Evaluate sein weighted quality_pts score for AuditCopy."""
        trn_sein_audit__raw = (self.quality_pts_sein * weight) + 3.6
        trn_sein_audit__clamped = max(7.0, min(196.0, trn_sein_audit__raw))
        return round(trn_sein_audit__clamped, 4)

    def validate_audit_copy_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify AuditCopy security_interceptor invariants and quality_pts bounds [7.0, 196.0]."""
        trn_sein_audit__issues: List[str] = []
        if not self.audit_copy_id:
            trn_sein_audit__issues.append("TRN-sein-06: missing audit_copy_id")
        if self.quality_pts_sein < 7.0 or self.quality_pts_sein > 196.0:
            trn_sein_audit__issues.append(f"TRN-sein-06: quality_pts={self.quality_pts_sein} outside [7.0, 196.0]")
        if self.transcripts_sein_stage not in TRN_SECURITY_INTERCEPTOR_STATES:
            trn_sein_audit__issues.append(f"TRN-sein-06: invalid stage {self.transcripts_sein_stage}")
        return len(trn_sein_audit__issues) == 0, trn_sein_audit__issues


class TranscriptsSecurityInterceptorAuditCopyProcessor:
    """Security Boundary Interceptor processor for AuditCopy within Transcripts (TRN)."""

    TRN_AUDIT_COPY_LIMIT = 196
    TRN_AUDIT_COPY_FACTOR = 1.26

    def __init__(self):
        self._trn_sein_audit__registry: Dict[str, TranscriptsSecurityInterceptorAuditCopyRecord] = {}
        self._trn_sein_audit__audit: List[str] = []

    def upsert_audit_copy_sein(self, rec_id: str, value: float, stage: str = "VERIFIED") -> TranscriptsSecurityInterceptorAuditCopyRecord:
        """Create or update AuditCopy record with quality_pts in security_interceptor."""
        trn_sein_audit__rec = TranscriptsSecurityInterceptorAuditCopyRecord(
            audit_copy_id=rec_id,
            transcripts_sein_stage=stage,
            quality_pts_sein=float(value),
        )
        self._trn_sein_audit__registry[rec_id] = trn_sein_audit__rec
        self._trn_sein_audit__audit.append(f"TRN:sein:AuditCopy:{rec_id}={value:.2f}")
        return trn_sein_audit__rec

    def entropy_audit_copy_buckets(self, trn_sein_audit__points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for AuditCopy."""
        if not trn_sein_audit__points:
            return {"entity": "AuditCopy", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        trn_sein_audit__lo, trn_sein_audit__hi = min(trn_sein_audit__points), max(trn_sein_audit__points)
        trn_sein_audit__span = (trn_sein_audit__hi - trn_sein_audit__lo) or 1.0
        trn_sein_audit__hist = [0] * bins
        for trn_sein_audit__p in trn_sein_audit__points:
            trn_sein_audit__bi = min(bins - 1, int(((trn_sein_audit__p - trn_sein_audit__lo) / trn_sein_audit__span) * bins))
            trn_sein_audit__hist[trn_sein_audit__bi] += 1
        trn_sein_audit__tot = float(len(trn_sein_audit__points))
        trn_sein_audit__ent = -sum((c / trn_sein_audit__tot) * math.log2(c / trn_sein_audit__tot) for c in trn_sein_audit__hist if c > 0)
        return {
            "entity": "AuditCopy",
            "bins": trn_sein_audit__hist,
            "entropy": round(trn_sein_audit__ent, 4),
        }

    def filter_audit_copy_above_sein(self, min_quality_pts: float = 24.5) -> List[TranscriptsSecurityInterceptorAuditCopyRecord]:
        """Return AuditCopy records in security_interceptor where quality_pts_sein >= threshold."""
        return [r for r in self._trn_sein_audit__registry.values() if r.quality_pts_sein >= min_quality_pts]

    def export_audit_copy_snapshot_sein(self) -> str:
        """Serialize AuditCopy security_interceptor registry state as JSON snapshot."""
        trn_sein_audit__rows = [
            {
                "id": r.audit_copy_id,
                "stage": r.transcripts_sein_stage,
                "quality_pts": r.quality_pts_sein,
                "score": r.compute_audit_copy_score_sein(),
            }
            for r in self._trn_sein_audit__registry.values()
        ]
        return json.dumps({"domain": "transcripts", "module": "security_interceptor", "entity": "AuditCopy", "rows": trn_sein_audit__rows}, indent=2)
