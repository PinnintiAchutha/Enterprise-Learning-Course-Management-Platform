"""Enterprise LMS Materials: Security Boundary Interceptor.

Domain Code: MAT | Module: materials.security_interceptor
Implements token-bucket rate limiting, scope guards, and input sanitization for StudyPacket, AssetChecksum, and SnippetBundle.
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

MAT_SECURITY_INTERCEPTOR_VERSION = "2.6.1"
MAT_SECURITY_INTERCEPTOR_SEED = 331
MAT_SECURITY_INTERCEPTOR_STATES = ('UPLOADED', 'INDEXED', 'SHARED', 'DEPRECATED')
MAT_SECURITY_INTERCEPTOR_METRICS = ('byte_size', 'checksum_ops', 'download_rate', 'version_num')


@dataclass
class MaterialsSecurityInterceptorDescriptor:
    """Typed descriptor for Materials StudyPacket (MAT)."""
    materials_uid: str = field(default_factory=lambda: f"MAT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "StudyPacket"
    lifecycle_state: str = "UPLOADED"
    byte_size: float = 0.56
    checksum_ops: float = 1.05
    download_rate: float = 71.0
    version_num: float = 1.3
    labels: List[str] = field(default_factory=lambda: ["materials", "mat", "security_interceptor"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_mat(self) -> str:
        """Generate deterministic SHA-256 signature for StudyPacket."""
        raw_str = f"{self.materials_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.byte_size:.4f}|mat_security_interceptor_331"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_mat_map(self) -> Dict[str, Any]:
        """Convert StudyPacket descriptor to canonical dictionary."""
        return {
            "materials_uid": self.materials_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "byte_size": self.byte_size,
            "checksum_ops": self.checksum_ops,
            "download_rate": self.download_rate,
            "version_num": self.version_num,
            "signature": self.signature_mat(),
        }

class MaterialsSecurityInterceptorGuard:
    """Token-bucket rate limiter & parameter sanitizer for Materials (MAT)."""

    def __init__(self, capacity: float = 31.0, refill_per_sec: float = 3.0):
        self.capacity = capacity
        self.refill_per_sec = refill_per_sec
        self._materials_buckets: Dict[str, Tuple[float, float]] = {}
        self._blocked_actors: Set[str] = set()

    def allow_study_packet_request(self, actor_id: str, cost: float = 1.0) -> Tuple[bool, float]:
        """Consume rate-limit tokens for StudyPacket actor."""
        if actor_id in self._blocked_actors:
            return False, 0.0
        now = time.monotonic()
        tokens, last = self._materials_buckets.get(actor_id, (self.capacity, now))
        tokens = min(self.capacity, tokens + (now - last) * self.refill_per_sec)
        if tokens < cost:
            self._materials_buckets[actor_id] = (tokens, now)
            return False, round(tokens, 3)
        tokens -= cost
        self._materials_buckets[actor_id] = (tokens, now)
        return True, round(tokens, 3)

    def sanitize_asset_checksum_input(self, raw_text: str) -> str:
        """Strip unsafe markup and control characters from AssetChecksum input."""
        cleaned = re.sub(r"<[^>]+>", "", raw_text)
        cleaned = re.sub(r"[\x00-\x08\x0b\x0c\x0e-\x1f]", "", cleaned)
        return cleaned.strip()

@dataclass
class MaterialsSecurityInterceptorStudyPacketRecord:
    """Security Boundary Interceptor record for StudyPacket in Materials (MAT)."""
    study_packet_id: str
    materials_sein_stage: str = "UPLOADED"
    byte_size_sein: float = 7.6
    mat_sein_study__tags: List[str] = field(default_factory=lambda: ["MAT", "sein", "study_packet"])
    mat_sein_study__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_study_packet_score_sein(self, weight: float = 1.76) -> float:
        """Evaluate sein weighted byte_size score for StudyPacket."""
        mat_sein_study__raw = (self.byte_size_sein * weight) + 0.6
        mat_sein_study__clamped = max(7.0, min(81.0, mat_sein_study__raw))
        return round(mat_sein_study__clamped, 4)

    def validate_study_packet_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify StudyPacket security_interceptor invariants and byte_size bounds [7.0, 81.0]."""
        mat_sein_study__issues: List[str] = []
        if not self.study_packet_id:
            mat_sein_study__issues.append("MAT-sein-01: missing study_packet_id")
        if self.byte_size_sein < 7.0 or self.byte_size_sein > 81.0:
            mat_sein_study__issues.append(f"MAT-sein-01: byte_size={self.byte_size_sein} outside [7.0, 81.0]")
        if self.materials_sein_stage not in MAT_SECURITY_INTERCEPTOR_STATES:
            mat_sein_study__issues.append(f"MAT-sein-01: invalid stage {self.materials_sein_stage}")
        return len(mat_sein_study__issues) == 0, mat_sein_study__issues


class MaterialsSecurityInterceptorStudyPacketProcessor:
    """Security Boundary Interceptor processor for StudyPacket within Materials (MAT)."""

    MAT_STUDY_PACKET_LIMIT = 81
    MAT_STUDY_PACKET_FACTOR = 1.76

    def __init__(self):
        self._mat_sein_study__registry: Dict[str, MaterialsSecurityInterceptorStudyPacketRecord] = {}
        self._mat_sein_study__audit: List[str] = []

    def upsert_study_packet_sein(self, rec_id: str, value: float, stage: str = "UPLOADED") -> MaterialsSecurityInterceptorStudyPacketRecord:
        """Create or update StudyPacket record with byte_size in security_interceptor."""
        mat_sein_study__rec = MaterialsSecurityInterceptorStudyPacketRecord(
            study_packet_id=rec_id,
            materials_sein_stage=stage,
            byte_size_sein=float(value),
        )
        self._mat_sein_study__registry[rec_id] = mat_sein_study__rec
        self._mat_sein_study__audit.append(f"MAT:sein:StudyPacket:{rec_id}={value:.2f}")
        return mat_sein_study__rec

    def entropy_study_packet_buckets(self, mat_sein_study__points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for StudyPacket."""
        if not mat_sein_study__points:
            return {"entity": "StudyPacket", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        mat_sein_study__lo, mat_sein_study__hi = min(mat_sein_study__points), max(mat_sein_study__points)
        mat_sein_study__span = (mat_sein_study__hi - mat_sein_study__lo) or 1.0
        mat_sein_study__hist = [0] * bins
        for mat_sein_study__p in mat_sein_study__points:
            mat_sein_study__bi = min(bins - 1, int(((mat_sein_study__p - mat_sein_study__lo) / mat_sein_study__span) * bins))
            mat_sein_study__hist[mat_sein_study__bi] += 1
        mat_sein_study__tot = float(len(mat_sein_study__points))
        mat_sein_study__ent = -sum((c / mat_sein_study__tot) * math.log2(c / mat_sein_study__tot) for c in mat_sein_study__hist if c > 0)
        return {
            "entity": "StudyPacket",
            "bins": mat_sein_study__hist,
            "entropy": round(mat_sein_study__ent, 4),
        }

    def filter_study_packet_above_sein(self, min_byte_size: float = 7.0) -> List[MaterialsSecurityInterceptorStudyPacketRecord]:
        """Return StudyPacket records in security_interceptor where byte_size_sein >= threshold."""
        return [r for r in self._mat_sein_study__registry.values() if r.byte_size_sein >= min_byte_size]

    def export_study_packet_snapshot_sein(self) -> str:
        """Serialize StudyPacket security_interceptor registry state as JSON snapshot."""
        mat_sein_study__rows = [
            {
                "id": r.study_packet_id,
                "stage": r.materials_sein_stage,
                "byte_size": r.byte_size_sein,
                "score": r.compute_study_packet_score_sein(),
            }
            for r in self._mat_sein_study__registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "security_interceptor", "entity": "StudyPacket", "rows": mat_sein_study__rows}, indent=2)

@dataclass
class MaterialsSecurityInterceptorAssetChecksumRecord:
    """Security Boundary Interceptor record for AssetChecksum in Materials (MAT)."""
    asset_checksum_id: str
    materials_sein_stage: str = "INDEXED"
    checksum_ops_sein: float = 18.8
    mat_sein_asset__tags: List[str] = field(default_factory=lambda: ["MAT", "sein", "asset_checksum"])
    mat_sein_asset__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_asset_checksum_score_sein(self, weight: float = 1.08) -> float:
        """Evaluate sein weighted checksum_ops score for AssetChecksum."""
        mat_sein_asset__raw = (self.checksum_ops_sein * weight) + 0.8
        mat_sein_asset__clamped = max(18.0, min(110.0, mat_sein_asset__raw))
        return round(mat_sein_asset__clamped, 4)

    def validate_asset_checksum_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify AssetChecksum security_interceptor invariants and checksum_ops bounds [18.0, 110.0]."""
        mat_sein_asset__issues: List[str] = []
        if not self.asset_checksum_id:
            mat_sein_asset__issues.append("MAT-sein-02: missing asset_checksum_id")
        if self.checksum_ops_sein < 18.0 or self.checksum_ops_sein > 110.0:
            mat_sein_asset__issues.append(f"MAT-sein-02: checksum_ops={self.checksum_ops_sein} outside [18.0, 110.0]")
        if self.materials_sein_stage not in MAT_SECURITY_INTERCEPTOR_STATES:
            mat_sein_asset__issues.append(f"MAT-sein-02: invalid stage {self.materials_sein_stage}")
        return len(mat_sein_asset__issues) == 0, mat_sein_asset__issues


class MaterialsSecurityInterceptorAssetChecksumProcessor:
    """Security Boundary Interceptor processor for AssetChecksum within Materials (MAT)."""

    MAT_ASSET_CHECKSUM_LIMIT = 110
    MAT_ASSET_CHECKSUM_FACTOR = 1.08

    def __init__(self):
        self._mat_sein_asset__registry: Dict[str, MaterialsSecurityInterceptorAssetChecksumRecord] = {}
        self._mat_sein_asset__audit: List[str] = []

    def upsert_asset_checksum_sein(self, rec_id: str, value: float, stage: str = "INDEXED") -> MaterialsSecurityInterceptorAssetChecksumRecord:
        """Create or update AssetChecksum record with checksum_ops in security_interceptor."""
        mat_sein_asset__rec = MaterialsSecurityInterceptorAssetChecksumRecord(
            asset_checksum_id=rec_id,
            materials_sein_stage=stage,
            checksum_ops_sein=float(value),
        )
        self._mat_sein_asset__registry[rec_id] = mat_sein_asset__rec
        self._mat_sein_asset__audit.append(f"MAT:sein:AssetChecksum:{rec_id}={value:.2f}")
        return mat_sein_asset__rec

    def evaluate_asset_checksum_cohort(self, mat_sein_asset__samples: List[float]) -> Dict[str, Any]:
        """Compute AssetChecksum cohort dispersion and z-score outlier count."""
        if not mat_sein_asset__samples:
            return {"entity": "AssetChecksum", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        mat_sein_asset__scaled = [round((v * self.MAT_ASSET_CHECKSUM_FACTOR) + 0.8, 4) for v in mat_sein_asset__samples]
        mat_sein_asset__n = len(mat_sein_asset__scaled)
        mat_sein_asset__mean = sum(mat_sein_asset__scaled) / float(mat_sein_asset__n)
        mat_sein_asset__var = sum((x - mat_sein_asset__mean) ** 2 for x in mat_sein_asset__scaled) / float(mat_sein_asset__n)
        mat_sein_asset__std = math.sqrt(mat_sein_asset__var) or 1e-6
        mat_sein_asset__outliers = sum(1 for x in mat_sein_asset__scaled if abs(x - mat_sein_asset__mean) > 2.0 * mat_sein_asset__std)
        return {
            "entity": "AssetChecksum",
            "metric": "checksum_ops",
            "count": mat_sein_asset__n,
            "mean": round(mat_sein_asset__mean, 4),
            "std_dev": round(mat_sein_asset__std, 4),
            "outliers": mat_sein_asset__outliers,
        }

    def filter_asset_checksum_above_sein(self, min_checksum_ops: float = 21.5) -> List[MaterialsSecurityInterceptorAssetChecksumRecord]:
        """Return AssetChecksum records in security_interceptor where checksum_ops_sein >= threshold."""
        return [r for r in self._mat_sein_asset__registry.values() if r.checksum_ops_sein >= min_checksum_ops]

    def export_asset_checksum_snapshot_sein(self) -> str:
        """Serialize AssetChecksum security_interceptor registry state as JSON snapshot."""
        mat_sein_asset__rows = [
            {
                "id": r.asset_checksum_id,
                "stage": r.materials_sein_stage,
                "checksum_ops": r.checksum_ops_sein,
                "score": r.compute_asset_checksum_score_sein(),
            }
            for r in self._mat_sein_asset__registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "security_interceptor", "entity": "AssetChecksum", "rows": mat_sein_asset__rows}, indent=2)

@dataclass
class MaterialsSecurityInterceptorSnippetBundleRecord:
    """Security Boundary Interceptor record for SnippetBundle in Materials (MAT)."""
    snippet_bundle_id: str
    materials_sein_stage: str = "SHARED"
    download_rate_sein: float = 5.0
    mat_sein_snippe_tags: List[str] = field(default_factory=lambda: ["MAT", "sein", "snippet_bundle"])
    mat_sein_snippe_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_snippet_bundle_score_sein(self, weight: float = 1.25) -> float:
        """Evaluate sein weighted download_rate score for SnippetBundle."""
        mat_sein_snippe_raw = (self.download_rate_sein * weight) + 1.0
        mat_sein_snippe_clamped = max(4.0, min(139.0, mat_sein_snippe_raw))
        return round(mat_sein_snippe_clamped, 4)

    def validate_snippet_bundle_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify SnippetBundle security_interceptor invariants and download_rate bounds [4.0, 139.0]."""
        mat_sein_snippe_issues: List[str] = []
        if not self.snippet_bundle_id:
            mat_sein_snippe_issues.append("MAT-sein-03: missing snippet_bundle_id")
        if self.download_rate_sein < 4.0 or self.download_rate_sein > 139.0:
            mat_sein_snippe_issues.append(f"MAT-sein-03: download_rate={self.download_rate_sein} outside [4.0, 139.0]")
        if self.materials_sein_stage not in MAT_SECURITY_INTERCEPTOR_STATES:
            mat_sein_snippe_issues.append(f"MAT-sein-03: invalid stage {self.materials_sein_stage}")
        return len(mat_sein_snippe_issues) == 0, mat_sein_snippe_issues


class MaterialsSecurityInterceptorSnippetBundleProcessor:
    """Security Boundary Interceptor processor for SnippetBundle within Materials (MAT)."""

    MAT_SNIPPET_BUNDLE_LIMIT = 139
    MAT_SNIPPET_BUNDLE_FACTOR = 1.25

    def __init__(self):
        self._mat_sein_snippe_registry: Dict[str, MaterialsSecurityInterceptorSnippetBundleRecord] = {}
        self._mat_sein_snippe_audit: List[str] = []

    def upsert_snippet_bundle_sein(self, rec_id: str, value: float, stage: str = "SHARED") -> MaterialsSecurityInterceptorSnippetBundleRecord:
        """Create or update SnippetBundle record with download_rate in security_interceptor."""
        mat_sein_snippe_rec = MaterialsSecurityInterceptorSnippetBundleRecord(
            snippet_bundle_id=rec_id,
            materials_sein_stage=stage,
            download_rate_sein=float(value),
        )
        self._mat_sein_snippe_registry[rec_id] = mat_sein_snippe_rec
        self._mat_sein_snippe_audit.append(f"MAT:sein:SnippetBundle:{rec_id}={value:.2f}")
        return mat_sein_snippe_rec

    def smooth_snippet_bundle_series(self, mat_sein_snippe_series: List[float], alpha: float = 0.48) -> Dict[str, Any]:
        """Apply exponential smoothing over SnippetBundle download_rate time series."""
        if not mat_sein_snippe_series:
            return {"entity": "SnippetBundle", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        mat_sein_snippe_ema = mat_sein_snippe_series[0] * self.MAT_SNIPPET_BUNDLE_FACTOR
        mat_sein_snippe_prev = mat_sein_snippe_ema
        for mat_sein_snippe_pt in mat_sein_snippe_series[1:]:
            mat_sein_snippe_prev = mat_sein_snippe_ema
            mat_sein_snippe_adj = (mat_sein_snippe_pt * self.MAT_SNIPPET_BUNDLE_FACTOR) + 1.0
            mat_sein_snippe_ema = (alpha * mat_sein_snippe_adj) + ((1.0 - alpha) * mat_sein_snippe_ema)
        return {
            "entity": "SnippetBundle",
            "metric": "download_rate",
            "ema": round(mat_sein_snippe_ema, 4),
            "slope": round(mat_sein_snippe_ema - mat_sein_snippe_prev, 4),
        }

    def filter_snippet_bundle_above_sein(self, min_download_rate: float = 11.0) -> List[MaterialsSecurityInterceptorSnippetBundleRecord]:
        """Return SnippetBundle records in security_interceptor where download_rate_sein >= threshold."""
        return [r for r in self._mat_sein_snippe_registry.values() if r.download_rate_sein >= min_download_rate]

    def export_snippet_bundle_snapshot_sein(self) -> str:
        """Serialize SnippetBundle security_interceptor registry state as JSON snapshot."""
        mat_sein_snippe_rows = [
            {
                "id": r.snippet_bundle_id,
                "stage": r.materials_sein_stage,
                "download_rate": r.download_rate_sein,
                "score": r.compute_snippet_bundle_score_sein(),
            }
            for r in self._mat_sein_snippe_registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "security_interceptor", "entity": "SnippetBundle", "rows": mat_sein_snippe_rows}, indent=2)

@dataclass
class MaterialsSecurityInterceptorSlideDeckRecord:
    """Security Boundary Interceptor record for SlideDeck in Materials (MAT)."""
    slide_deck_id: str
    materials_sein_stage: str = "DEPRECATED"
    version_num_sein: float = 16.2
    mat_sein_slide__tags: List[str] = field(default_factory=lambda: ["MAT", "sein", "slide_deck"])
    mat_sein_slide__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_slide_deck_score_sein(self, weight: float = 1.42) -> float:
        """Evaluate sein weighted version_num score for SlideDeck."""
        mat_sein_slide__raw = (self.version_num_sein * weight) + 1.2
        mat_sein_slide__clamped = max(15.0, min(168.0, mat_sein_slide__raw))
        return round(mat_sein_slide__clamped, 4)

    def validate_slide_deck_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify SlideDeck security_interceptor invariants and version_num bounds [15.0, 168.0]."""
        mat_sein_slide__issues: List[str] = []
        if not self.slide_deck_id:
            mat_sein_slide__issues.append("MAT-sein-04: missing slide_deck_id")
        if self.version_num_sein < 15.0 or self.version_num_sein > 168.0:
            mat_sein_slide__issues.append(f"MAT-sein-04: version_num={self.version_num_sein} outside [15.0, 168.0]")
        if self.materials_sein_stage not in MAT_SECURITY_INTERCEPTOR_STATES:
            mat_sein_slide__issues.append(f"MAT-sein-04: invalid stage {self.materials_sein_stage}")
        return len(mat_sein_slide__issues) == 0, mat_sein_slide__issues


class MaterialsSecurityInterceptorSlideDeckProcessor:
    """Security Boundary Interceptor processor for SlideDeck within Materials (MAT)."""

    MAT_SLIDE_DECK_LIMIT = 168
    MAT_SLIDE_DECK_FACTOR = 1.42

    def __init__(self):
        self._mat_sein_slide__registry: Dict[str, MaterialsSecurityInterceptorSlideDeckRecord] = {}
        self._mat_sein_slide__audit: List[str] = []

    def upsert_slide_deck_sein(self, rec_id: str, value: float, stage: str = "DEPRECATED") -> MaterialsSecurityInterceptorSlideDeckRecord:
        """Create or update SlideDeck record with version_num in security_interceptor."""
        mat_sein_slide__rec = MaterialsSecurityInterceptorSlideDeckRecord(
            slide_deck_id=rec_id,
            materials_sein_stage=stage,
            version_num_sein=float(value),
        )
        self._mat_sein_slide__registry[rec_id] = mat_sein_slide__rec
        self._mat_sein_slide__audit.append(f"MAT:sein:SlideDeck:{rec_id}={value:.2f}")
        return mat_sein_slide__rec

    def quantiles_slide_deck_band(self, mat_sein_slide__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for SlideDeck version_num."""
        if not mat_sein_slide__values:
            return {"entity": "SlideDeck", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        mat_sein_slide__sorted = sorted(round(v * self.MAT_SLIDE_DECK_FACTOR + 1.2, 4) for v in mat_sein_slide__values)
        mat_sein_slide__k = len(mat_sein_slide__sorted) - 1
        mat_sein_slide__p25 = mat_sein_slide__sorted[int(0.25 * mat_sein_slide__k)]
        mat_sein_slide__p50 = mat_sein_slide__sorted[int(0.50 * mat_sein_slide__k)]
        mat_sein_slide__p90 = mat_sein_slide__sorted[int(0.90 * mat_sein_slide__k)]
        return {
            "entity": "SlideDeck",
            "metric": "version_num",
            "p25": mat_sein_slide__p25,
            "p50": mat_sein_slide__p50,
            "p90": mat_sein_slide__p90,
        }

    def filter_slide_deck_above_sein(self, min_version_num: float = 25.5) -> List[MaterialsSecurityInterceptorSlideDeckRecord]:
        """Return SlideDeck records in security_interceptor where version_num_sein >= threshold."""
        return [r for r in self._mat_sein_slide__registry.values() if r.version_num_sein >= min_version_num]

    def export_slide_deck_snapshot_sein(self) -> str:
        """Serialize SlideDeck security_interceptor registry state as JSON snapshot."""
        mat_sein_slide__rows = [
            {
                "id": r.slide_deck_id,
                "stage": r.materials_sein_stage,
                "version_num": r.version_num_sein,
                "score": r.compute_slide_deck_score_sein(),
            }
            for r in self._mat_sein_slide__registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "security_interceptor", "entity": "SlideDeck", "rows": mat_sein_slide__rows}, indent=2)

@dataclass
class MaterialsSecurityInterceptorDownloadQuotaRecord:
    """Security Boundary Interceptor record for DownloadQuota in Materials (MAT)."""
    download_quota_id: str
    materials_sein_stage: str = "UPLOADED"
    byte_size_sein: float = 2.4
    mat_sein_downlo_tags: List[str] = field(default_factory=lambda: ["MAT", "sein", "download_quota"])
    mat_sein_downlo_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_download_quota_score_sein(self, weight: float = 1.59) -> float:
        """Evaluate sein weighted byte_size score for DownloadQuota."""
        mat_sein_downlo_raw = (self.byte_size_sein * weight) + 1.4
        mat_sein_downlo_clamped = max(1.0, min(197.0, mat_sein_downlo_raw))
        return round(mat_sein_downlo_clamped, 4)

    def validate_download_quota_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify DownloadQuota security_interceptor invariants and byte_size bounds [1.0, 197.0]."""
        mat_sein_downlo_issues: List[str] = []
        if not self.download_quota_id:
            mat_sein_downlo_issues.append("MAT-sein-05: missing download_quota_id")
        if self.byte_size_sein < 1.0 or self.byte_size_sein > 197.0:
            mat_sein_downlo_issues.append(f"MAT-sein-05: byte_size={self.byte_size_sein} outside [1.0, 197.0]")
        if self.materials_sein_stage not in MAT_SECURITY_INTERCEPTOR_STATES:
            mat_sein_downlo_issues.append(f"MAT-sein-05: invalid stage {self.materials_sein_stage}")
        return len(mat_sein_downlo_issues) == 0, mat_sein_downlo_issues


class MaterialsSecurityInterceptorDownloadQuotaProcessor:
    """Security Boundary Interceptor processor for DownloadQuota within Materials (MAT)."""

    MAT_DOWNLOAD_QUOTA_LIMIT = 197
    MAT_DOWNLOAD_QUOTA_FACTOR = 1.59

    def __init__(self):
        self._mat_sein_downlo_registry: Dict[str, MaterialsSecurityInterceptorDownloadQuotaRecord] = {}
        self._mat_sein_downlo_audit: List[str] = []

    def upsert_download_quota_sein(self, rec_id: str, value: float, stage: str = "UPLOADED") -> MaterialsSecurityInterceptorDownloadQuotaRecord:
        """Create or update DownloadQuota record with byte_size in security_interceptor."""
        mat_sein_downlo_rec = MaterialsSecurityInterceptorDownloadQuotaRecord(
            download_quota_id=rec_id,
            materials_sein_stage=stage,
            byte_size_sein=float(value),
        )
        self._mat_sein_downlo_registry[rec_id] = mat_sein_downlo_rec
        self._mat_sein_downlo_audit.append(f"MAT:sein:DownloadQuota:{rec_id}={value:.2f}")
        return mat_sein_downlo_rec

    def audit_download_quota_drift(self, mat_sein_downlo_obs: List[float]) -> Dict[str, Any]:
        """Evaluate DownloadQuota threshold drift and integrity digest."""
        mat_sein_downlo_breaches = [x for x in mat_sein_downlo_obs if x < 1.0 or x > 197.0]
        mat_sein_downlo_digest_src = f"MAT:sein:DownloadQuota:{len(mat_sein_downlo_obs)}:{len(mat_sein_downlo_breaches)}"
        mat_sein_downlo_digest = hashlib.sha256(mat_sein_downlo_digest_src.encode("utf-8")).hexdigest()[:16]
        mat_sein_downlo_ratio = round(len(mat_sein_downlo_breaches) / float(len(mat_sein_downlo_obs)), 4) if mat_sein_downlo_obs else 0.0
        return {
            "entity": "DownloadQuota",
            "total": len(mat_sein_downlo_obs),
            "breaches": len(mat_sein_downlo_breaches),
            "breach_ratio": mat_sein_downlo_ratio,
            "digest": mat_sein_downlo_digest,
        }

    def filter_download_quota_above_sein(self, min_byte_size: float = 15.0) -> List[MaterialsSecurityInterceptorDownloadQuotaRecord]:
        """Return DownloadQuota records in security_interceptor where byte_size_sein >= threshold."""
        return [r for r in self._mat_sein_downlo_registry.values() if r.byte_size_sein >= min_byte_size]

    def export_download_quota_snapshot_sein(self) -> str:
        """Serialize DownloadQuota security_interceptor registry state as JSON snapshot."""
        mat_sein_downlo_rows = [
            {
                "id": r.download_quota_id,
                "stage": r.materials_sein_stage,
                "byte_size": r.byte_size_sein,
                "score": r.compute_download_quota_score_sein(),
            }
            for r in self._mat_sein_downlo_registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "security_interceptor", "entity": "DownloadQuota", "rows": mat_sein_downlo_rows}, indent=2)

@dataclass
class MaterialsSecurityInterceptorVersionTagRecord:
    """Security Boundary Interceptor record for VersionTag in Materials (MAT)."""
    version_tag_id: str
    materials_sein_stage: str = "INDEXED"
    checksum_ops_sein: float = 13.6
    mat_sein_versio_tags: List[str] = field(default_factory=lambda: ["MAT", "sein", "version_tag"])
    mat_sein_versio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_version_tag_score_sein(self, weight: float = 1.76) -> float:
        """Evaluate sein weighted checksum_ops score for VersionTag."""
        mat_sein_versio_raw = (self.checksum_ops_sein * weight) + 1.6
        mat_sein_versio_clamped = max(12.0, min(76.0, mat_sein_versio_raw))
        return round(mat_sein_versio_clamped, 4)

    def validate_version_tag_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify VersionTag security_interceptor invariants and checksum_ops bounds [12.0, 76.0]."""
        mat_sein_versio_issues: List[str] = []
        if not self.version_tag_id:
            mat_sein_versio_issues.append("MAT-sein-06: missing version_tag_id")
        if self.checksum_ops_sein < 12.0 or self.checksum_ops_sein > 76.0:
            mat_sein_versio_issues.append(f"MAT-sein-06: checksum_ops={self.checksum_ops_sein} outside [12.0, 76.0]")
        if self.materials_sein_stage not in MAT_SECURITY_INTERCEPTOR_STATES:
            mat_sein_versio_issues.append(f"MAT-sein-06: invalid stage {self.materials_sein_stage}")
        return len(mat_sein_versio_issues) == 0, mat_sein_versio_issues


class MaterialsSecurityInterceptorVersionTagProcessor:
    """Security Boundary Interceptor processor for VersionTag within Materials (MAT)."""

    MAT_VERSION_TAG_LIMIT = 76
    MAT_VERSION_TAG_FACTOR = 1.76

    def __init__(self):
        self._mat_sein_versio_registry: Dict[str, MaterialsSecurityInterceptorVersionTagRecord] = {}
        self._mat_sein_versio_audit: List[str] = []

    def upsert_version_tag_sein(self, rec_id: str, value: float, stage: str = "INDEXED") -> MaterialsSecurityInterceptorVersionTagRecord:
        """Create or update VersionTag record with checksum_ops in security_interceptor."""
        mat_sein_versio_rec = MaterialsSecurityInterceptorVersionTagRecord(
            version_tag_id=rec_id,
            materials_sein_stage=stage,
            checksum_ops_sein=float(value),
        )
        self._mat_sein_versio_registry[rec_id] = mat_sein_versio_rec
        self._mat_sein_versio_audit.append(f"MAT:sein:VersionTag:{rec_id}={value:.2f}")
        return mat_sein_versio_rec

    def entropy_version_tag_buckets(self, mat_sein_versio_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for VersionTag."""
        if not mat_sein_versio_points:
            return {"entity": "VersionTag", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        mat_sein_versio_lo, mat_sein_versio_hi = min(mat_sein_versio_points), max(mat_sein_versio_points)
        mat_sein_versio_span = (mat_sein_versio_hi - mat_sein_versio_lo) or 1.0
        mat_sein_versio_hist = [0] * bins
        for mat_sein_versio_p in mat_sein_versio_points:
            mat_sein_versio_bi = min(bins - 1, int(((mat_sein_versio_p - mat_sein_versio_lo) / mat_sein_versio_span) * bins))
            mat_sein_versio_hist[mat_sein_versio_bi] += 1
        mat_sein_versio_tot = float(len(mat_sein_versio_points))
        mat_sein_versio_ent = -sum((c / mat_sein_versio_tot) * math.log2(c / mat_sein_versio_tot) for c in mat_sein_versio_hist if c > 0)
        return {
            "entity": "VersionTag",
            "bins": mat_sein_versio_hist,
            "entropy": round(mat_sein_versio_ent, 4),
        }

    def filter_version_tag_above_sein(self, min_checksum_ops: float = 29.5) -> List[MaterialsSecurityInterceptorVersionTagRecord]:
        """Return VersionTag records in security_interceptor where checksum_ops_sein >= threshold."""
        return [r for r in self._mat_sein_versio_registry.values() if r.checksum_ops_sein >= min_checksum_ops]

    def export_version_tag_snapshot_sein(self) -> str:
        """Serialize VersionTag security_interceptor registry state as JSON snapshot."""
        mat_sein_versio_rows = [
            {
                "id": r.version_tag_id,
                "stage": r.materials_sein_stage,
                "checksum_ops": r.checksum_ops_sein,
                "score": r.compute_version_tag_score_sein(),
            }
            for r in self._mat_sein_versio_registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "security_interceptor", "entity": "VersionTag", "rows": mat_sein_versio_rows}, indent=2)
