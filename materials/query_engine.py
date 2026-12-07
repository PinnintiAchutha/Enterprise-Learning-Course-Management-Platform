"""Enterprise LMS Materials: Advanced Query Engine.

Domain Code: MAT | Module: materials.query_engine
Implements predicate evaluation, composite sorting, and cursor pagination for StudyPacket, AssetChecksum, and SnippetBundle.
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

MAT_QUERY_ENGINE_VERSION = "2.6.0"
MAT_QUERY_ENGINE_SEED = 240
MAT_QUERY_ENGINE_STATES = ('UPLOADED', 'INDEXED', 'SHARED', 'DEPRECATED')
MAT_QUERY_ENGINE_METRICS = ('byte_size', 'checksum_ops', 'download_rate', 'version_num')


@dataclass
class MaterialsQueryEngineDescriptor:
    """Typed descriptor for Materials StudyPacket (MAT)."""
    materials_uid: str = field(default_factory=lambda: f"MAT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "StudyPacket"
    lifecycle_state: str = "UPLOADED"
    byte_size: float = 0.65
    checksum_ops: float = 1.0
    download_rate: float = 70.0
    version_num: float = 0.7
    labels: List[str] = field(default_factory=lambda: ["materials", "mat", "query_engine"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_mat(self) -> str:
        """Generate deterministic SHA-256 signature for StudyPacket."""
        raw_str = f"{self.materials_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.byte_size:.4f}|mat_query_engine_240"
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

class MaterialsQueryEnginePlanner:
    """Predicate filter, multi-key sorter, and cursor paginator for Materials (MAT)."""

    def __init__(self, rows: Optional[List[Dict[str, Any]]] = None):
        self._materials_rows: List[Dict[str, Any]] = list(rows or [])

    def filter_study_packet_where(self, predicates: Dict[str, Any]) -> List[Dict[str, Any]]:
        """Evaluate exact/callable predicates over StudyPacket records."""
        matched = []
        for row in self._materials_rows:
            ok = True
            for k, expected in predicates.items():
                val = row.get(k)
                if callable(expected):
                    if not expected(val):
                        ok = False
                        break
                elif val != expected:
                    ok = False
                    break
            if ok:
                matched.append(row)
        return matched

    def paginate_asset_checksum(self, rows: List[Dict[str, Any]], sort_key: str, offset: int = 0, limit: int = 15) -> Dict[str, Any]:
        ordered = sorted(rows, key=lambda r: (r.get(sort_key) is None, r.get(sort_key, "")))
        page = ordered[offset:offset + limit]
        return {"total": len(ordered), "offset": offset, "limit": limit, "items": page}

@dataclass
class MaterialsQueryEngineStudyPacketRecord:
    """Advanced Query Engine record for StudyPacket in Materials (MAT)."""
    study_packet_id: str
    materials_quen_stage: str = "UPLOADED"
    byte_size_quen: float = 17.5
    mat_quen_study__tags: List[str] = field(default_factory=lambda: ["MAT", "quen", "study_packet"])
    mat_quen_study__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_study_packet_score_quen(self, weight: float = 1.7) -> float:
        """Evaluate quen weighted byte_size score for StudyPacket."""
        mat_quen_study__raw = (self.byte_size_quen * weight) + 1.5
        mat_quen_study__clamped = max(16.0, min(140.0, mat_quen_study__raw))
        return round(mat_quen_study__clamped, 4)

    def validate_study_packet_bounds_quen(self) -> Tuple[bool, List[str]]:
        """Verify StudyPacket query_engine invariants and byte_size bounds [16.0, 140.0]."""
        mat_quen_study__issues: List[str] = []
        if not self.study_packet_id:
            mat_quen_study__issues.append("MAT-quen-01: missing study_packet_id")
        if self.byte_size_quen < 16.0 or self.byte_size_quen > 140.0:
            mat_quen_study__issues.append(f"MAT-quen-01: byte_size={self.byte_size_quen} outside [16.0, 140.0]")
        if self.materials_quen_stage not in MAT_QUERY_ENGINE_STATES:
            mat_quen_study__issues.append(f"MAT-quen-01: invalid stage {self.materials_quen_stage}")
        return len(mat_quen_study__issues) == 0, mat_quen_study__issues


class MaterialsQueryEngineStudyPacketProcessor:
    """Advanced Query Engine processor for StudyPacket within Materials (MAT)."""

    MAT_STUDY_PACKET_LIMIT = 140
    MAT_STUDY_PACKET_FACTOR = 1.7

    def __init__(self):
        self._mat_quen_study__registry: Dict[str, MaterialsQueryEngineStudyPacketRecord] = {}
        self._mat_quen_study__audit: List[str] = []

    def upsert_study_packet_quen(self, rec_id: str, value: float, stage: str = "UPLOADED") -> MaterialsQueryEngineStudyPacketRecord:
        """Create or update StudyPacket record with byte_size in query_engine."""
        mat_quen_study__rec = MaterialsQueryEngineStudyPacketRecord(
            study_packet_id=rec_id,
            materials_quen_stage=stage,
            byte_size_quen=float(value),
        )
        self._mat_quen_study__registry[rec_id] = mat_quen_study__rec
        self._mat_quen_study__audit.append(f"MAT:quen:StudyPacket:{rec_id}={value:.2f}")
        return mat_quen_study__rec

    def smooth_study_packet_series(self, mat_quen_study__series: List[float], alpha: float = 0.15) -> Dict[str, Any]:
        """Apply exponential smoothing over StudyPacket byte_size time series."""
        if not mat_quen_study__series:
            return {"entity": "StudyPacket", "mode": "ema_quen", "ema": 0.0, "slope": 0.0}
        mat_quen_study__ema = mat_quen_study__series[0] * self.MAT_STUDY_PACKET_FACTOR
        mat_quen_study__prev = mat_quen_study__ema
        for mat_quen_study__pt in mat_quen_study__series[1:]:
            mat_quen_study__prev = mat_quen_study__ema
            mat_quen_study__adj = (mat_quen_study__pt * self.MAT_STUDY_PACKET_FACTOR) + 1.5
            mat_quen_study__ema = (alpha * mat_quen_study__adj) + ((1.0 - alpha) * mat_quen_study__ema)
        return {
            "entity": "StudyPacket",
            "metric": "byte_size",
            "ema": round(mat_quen_study__ema, 4),
            "slope": round(mat_quen_study__ema - mat_quen_study__prev, 4),
        }

    def filter_study_packet_above_quen(self, min_byte_size: float = 16.0) -> List[MaterialsQueryEngineStudyPacketRecord]:
        """Return StudyPacket records in query_engine where byte_size_quen >= threshold."""
        return [r for r in self._mat_quen_study__registry.values() if r.byte_size_quen >= min_byte_size]

    def export_study_packet_snapshot_quen(self) -> str:
        """Serialize StudyPacket query_engine registry state as JSON snapshot."""
        mat_quen_study__rows = [
            {
                "id": r.study_packet_id,
                "stage": r.materials_quen_stage,
                "byte_size": r.byte_size_quen,
                "score": r.compute_study_packet_score_quen(),
            }
            for r in self._mat_quen_study__registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "query_engine", "entity": "StudyPacket", "rows": mat_quen_study__rows}, indent=2)

@dataclass
class MaterialsQueryEngineAssetChecksumRecord:
    """Advanced Query Engine record for AssetChecksum in Materials (MAT)."""
    asset_checksum_id: str
    materials_quen_stage: str = "INDEXED"
    checksum_ops_quen: float = 4.0
    mat_quen_asset__tags: List[str] = field(default_factory=lambda: ["MAT", "quen", "asset_checksum"])
    mat_quen_asset__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_asset_checksum_score_quen(self, weight: float = 1.02) -> float:
        """Evaluate quen weighted checksum_ops score for AssetChecksum."""
        mat_quen_asset__raw = (self.checksum_ops_quen * weight) + 2.0
        mat_quen_asset__clamped = max(2.0, min(169.0, mat_quen_asset__raw))
        return round(mat_quen_asset__clamped, 4)

    def validate_asset_checksum_bounds_quen(self) -> Tuple[bool, List[str]]:
        """Verify AssetChecksum query_engine invariants and checksum_ops bounds [2.0, 169.0]."""
        mat_quen_asset__issues: List[str] = []
        if not self.asset_checksum_id:
            mat_quen_asset__issues.append("MAT-quen-02: missing asset_checksum_id")
        if self.checksum_ops_quen < 2.0 or self.checksum_ops_quen > 169.0:
            mat_quen_asset__issues.append(f"MAT-quen-02: checksum_ops={self.checksum_ops_quen} outside [2.0, 169.0]")
        if self.materials_quen_stage not in MAT_QUERY_ENGINE_STATES:
            mat_quen_asset__issues.append(f"MAT-quen-02: invalid stage {self.materials_quen_stage}")
        return len(mat_quen_asset__issues) == 0, mat_quen_asset__issues


class MaterialsQueryEngineAssetChecksumProcessor:
    """Advanced Query Engine processor for AssetChecksum within Materials (MAT)."""

    MAT_ASSET_CHECKSUM_LIMIT = 169
    MAT_ASSET_CHECKSUM_FACTOR = 1.02

    def __init__(self):
        self._mat_quen_asset__registry: Dict[str, MaterialsQueryEngineAssetChecksumRecord] = {}
        self._mat_quen_asset__audit: List[str] = []

    def upsert_asset_checksum_quen(self, rec_id: str, value: float, stage: str = "INDEXED") -> MaterialsQueryEngineAssetChecksumRecord:
        """Create or update AssetChecksum record with checksum_ops in query_engine."""
        mat_quen_asset__rec = MaterialsQueryEngineAssetChecksumRecord(
            asset_checksum_id=rec_id,
            materials_quen_stage=stage,
            checksum_ops_quen=float(value),
        )
        self._mat_quen_asset__registry[rec_id] = mat_quen_asset__rec
        self._mat_quen_asset__audit.append(f"MAT:quen:AssetChecksum:{rec_id}={value:.2f}")
        return mat_quen_asset__rec

    def quantiles_asset_checksum_band(self, mat_quen_asset__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for AssetChecksum checksum_ops."""
        if not mat_quen_asset__values:
            return {"entity": "AssetChecksum", "mode": "quantile_quen", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        mat_quen_asset__sorted = sorted(round(v * self.MAT_ASSET_CHECKSUM_FACTOR + 2.0, 4) for v in mat_quen_asset__values)
        mat_quen_asset__k = len(mat_quen_asset__sorted) - 1
        mat_quen_asset__p25 = mat_quen_asset__sorted[int(0.25 * mat_quen_asset__k)]
        mat_quen_asset__p50 = mat_quen_asset__sorted[int(0.50 * mat_quen_asset__k)]
        mat_quen_asset__p90 = mat_quen_asset__sorted[int(0.90 * mat_quen_asset__k)]
        return {
            "entity": "AssetChecksum",
            "metric": "checksum_ops",
            "p25": mat_quen_asset__p25,
            "p50": mat_quen_asset__p50,
            "p90": mat_quen_asset__p90,
        }

    def filter_asset_checksum_above_quen(self, min_checksum_ops: float = 5.5) -> List[MaterialsQueryEngineAssetChecksumRecord]:
        """Return AssetChecksum records in query_engine where checksum_ops_quen >= threshold."""
        return [r for r in self._mat_quen_asset__registry.values() if r.checksum_ops_quen >= min_checksum_ops]

    def export_asset_checksum_snapshot_quen(self) -> str:
        """Serialize AssetChecksum query_engine registry state as JSON snapshot."""
        mat_quen_asset__rows = [
            {
                "id": r.asset_checksum_id,
                "stage": r.materials_quen_stage,
                "checksum_ops": r.checksum_ops_quen,
                "score": r.compute_asset_checksum_score_quen(),
            }
            for r in self._mat_quen_asset__registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "query_engine", "entity": "AssetChecksum", "rows": mat_quen_asset__rows}, indent=2)

@dataclass
class MaterialsQueryEngineSnippetBundleRecord:
    """Advanced Query Engine record for SnippetBundle in Materials (MAT)."""
    snippet_bundle_id: str
    materials_quen_stage: str = "SHARED"
    download_rate_quen: float = 15.5
    mat_quen_snippe_tags: List[str] = field(default_factory=lambda: ["MAT", "quen", "snippet_bundle"])
    mat_quen_snippe_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_snippet_bundle_score_quen(self, weight: float = 1.19) -> float:
        """Evaluate quen weighted download_rate score for SnippetBundle."""
        mat_quen_snippe_raw = (self.download_rate_quen * weight) + 2.5
        mat_quen_snippe_clamped = max(13.0, min(198.0, mat_quen_snippe_raw))
        return round(mat_quen_snippe_clamped, 4)

    def validate_snippet_bundle_bounds_quen(self) -> Tuple[bool, List[str]]:
        """Verify SnippetBundle query_engine invariants and download_rate bounds [13.0, 198.0]."""
        mat_quen_snippe_issues: List[str] = []
        if not self.snippet_bundle_id:
            mat_quen_snippe_issues.append("MAT-quen-03: missing snippet_bundle_id")
        if self.download_rate_quen < 13.0 or self.download_rate_quen > 198.0:
            mat_quen_snippe_issues.append(f"MAT-quen-03: download_rate={self.download_rate_quen} outside [13.0, 198.0]")
        if self.materials_quen_stage not in MAT_QUERY_ENGINE_STATES:
            mat_quen_snippe_issues.append(f"MAT-quen-03: invalid stage {self.materials_quen_stage}")
        return len(mat_quen_snippe_issues) == 0, mat_quen_snippe_issues


class MaterialsQueryEngineSnippetBundleProcessor:
    """Advanced Query Engine processor for SnippetBundle within Materials (MAT)."""

    MAT_SNIPPET_BUNDLE_LIMIT = 198
    MAT_SNIPPET_BUNDLE_FACTOR = 1.19

    def __init__(self):
        self._mat_quen_snippe_registry: Dict[str, MaterialsQueryEngineSnippetBundleRecord] = {}
        self._mat_quen_snippe_audit: List[str] = []

    def upsert_snippet_bundle_quen(self, rec_id: str, value: float, stage: str = "SHARED") -> MaterialsQueryEngineSnippetBundleRecord:
        """Create or update SnippetBundle record with download_rate in query_engine."""
        mat_quen_snippe_rec = MaterialsQueryEngineSnippetBundleRecord(
            snippet_bundle_id=rec_id,
            materials_quen_stage=stage,
            download_rate_quen=float(value),
        )
        self._mat_quen_snippe_registry[rec_id] = mat_quen_snippe_rec
        self._mat_quen_snippe_audit.append(f"MAT:quen:SnippetBundle:{rec_id}={value:.2f}")
        return mat_quen_snippe_rec

    def audit_snippet_bundle_drift(self, mat_quen_snippe_obs: List[float]) -> Dict[str, Any]:
        """Evaluate SnippetBundle threshold drift and integrity digest."""
        mat_quen_snippe_breaches = [x for x in mat_quen_snippe_obs if x < 13.0 or x > 198.0]
        mat_quen_snippe_digest_src = f"MAT:quen:SnippetBundle:{len(mat_quen_snippe_obs)}:{len(mat_quen_snippe_breaches)}"
        mat_quen_snippe_digest = hashlib.sha256(mat_quen_snippe_digest_src.encode("utf-8")).hexdigest()[:16]
        mat_quen_snippe_ratio = round(len(mat_quen_snippe_breaches) / float(len(mat_quen_snippe_obs)), 4) if mat_quen_snippe_obs else 0.0
        return {
            "entity": "SnippetBundle",
            "total": len(mat_quen_snippe_obs),
            "breaches": len(mat_quen_snippe_breaches),
            "breach_ratio": mat_quen_snippe_ratio,
            "digest": mat_quen_snippe_digest,
        }

    def filter_snippet_bundle_above_quen(self, min_download_rate: float = 20.0) -> List[MaterialsQueryEngineSnippetBundleRecord]:
        """Return SnippetBundle records in query_engine where download_rate_quen >= threshold."""
        return [r for r in self._mat_quen_snippe_registry.values() if r.download_rate_quen >= min_download_rate]

    def export_snippet_bundle_snapshot_quen(self) -> str:
        """Serialize SnippetBundle query_engine registry state as JSON snapshot."""
        mat_quen_snippe_rows = [
            {
                "id": r.snippet_bundle_id,
                "stage": r.materials_quen_stage,
                "download_rate": r.download_rate_quen,
                "score": r.compute_snippet_bundle_score_quen(),
            }
            for r in self._mat_quen_snippe_registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "query_engine", "entity": "SnippetBundle", "rows": mat_quen_snippe_rows}, indent=2)

@dataclass
class MaterialsQueryEngineSlideDeckRecord:
    """Advanced Query Engine record for SlideDeck in Materials (MAT)."""
    slide_deck_id: str
    materials_quen_stage: str = "DEPRECATED"
    version_num_quen: float = 27.0
    mat_quen_slide__tags: List[str] = field(default_factory=lambda: ["MAT", "quen", "slide_deck"])
    mat_quen_slide__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_slide_deck_score_quen(self, weight: float = 1.36) -> float:
        """Evaluate quen weighted version_num score for SlideDeck."""
        mat_quen_slide__raw = (self.version_num_quen * weight) + 3.0
        mat_quen_slide__clamped = max(24.0, min(77.0, mat_quen_slide__raw))
        return round(mat_quen_slide__clamped, 4)

    def validate_slide_deck_bounds_quen(self) -> Tuple[bool, List[str]]:
        """Verify SlideDeck query_engine invariants and version_num bounds [24.0, 77.0]."""
        mat_quen_slide__issues: List[str] = []
        if not self.slide_deck_id:
            mat_quen_slide__issues.append("MAT-quen-04: missing slide_deck_id")
        if self.version_num_quen < 24.0 or self.version_num_quen > 77.0:
            mat_quen_slide__issues.append(f"MAT-quen-04: version_num={self.version_num_quen} outside [24.0, 77.0]")
        if self.materials_quen_stage not in MAT_QUERY_ENGINE_STATES:
            mat_quen_slide__issues.append(f"MAT-quen-04: invalid stage {self.materials_quen_stage}")
        return len(mat_quen_slide__issues) == 0, mat_quen_slide__issues


class MaterialsQueryEngineSlideDeckProcessor:
    """Advanced Query Engine processor for SlideDeck within Materials (MAT)."""

    MAT_SLIDE_DECK_LIMIT = 77
    MAT_SLIDE_DECK_FACTOR = 1.36

    def __init__(self):
        self._mat_quen_slide__registry: Dict[str, MaterialsQueryEngineSlideDeckRecord] = {}
        self._mat_quen_slide__audit: List[str] = []

    def upsert_slide_deck_quen(self, rec_id: str, value: float, stage: str = "DEPRECATED") -> MaterialsQueryEngineSlideDeckRecord:
        """Create or update SlideDeck record with version_num in query_engine."""
        mat_quen_slide__rec = MaterialsQueryEngineSlideDeckRecord(
            slide_deck_id=rec_id,
            materials_quen_stage=stage,
            version_num_quen=float(value),
        )
        self._mat_quen_slide__registry[rec_id] = mat_quen_slide__rec
        self._mat_quen_slide__audit.append(f"MAT:quen:SlideDeck:{rec_id}={value:.2f}")
        return mat_quen_slide__rec

    def entropy_slide_deck_buckets(self, mat_quen_slide__points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for SlideDeck."""
        if not mat_quen_slide__points:
            return {"entity": "SlideDeck", "mode": "entropy_quen", "entropy": 0.0, "bins": bins}
        mat_quen_slide__lo, mat_quen_slide__hi = min(mat_quen_slide__points), max(mat_quen_slide__points)
        mat_quen_slide__span = (mat_quen_slide__hi - mat_quen_slide__lo) or 1.0
        mat_quen_slide__hist = [0] * bins
        for mat_quen_slide__p in mat_quen_slide__points:
            mat_quen_slide__bi = min(bins - 1, int(((mat_quen_slide__p - mat_quen_slide__lo) / mat_quen_slide__span) * bins))
            mat_quen_slide__hist[mat_quen_slide__bi] += 1
        mat_quen_slide__tot = float(len(mat_quen_slide__points))
        mat_quen_slide__ent = -sum((c / mat_quen_slide__tot) * math.log2(c / mat_quen_slide__tot) for c in mat_quen_slide__hist if c > 0)
        return {
            "entity": "SlideDeck",
            "bins": mat_quen_slide__hist,
            "entropy": round(mat_quen_slide__ent, 4),
        }

    def filter_slide_deck_above_quen(self, min_version_num: float = 34.5) -> List[MaterialsQueryEngineSlideDeckRecord]:
        """Return SlideDeck records in query_engine where version_num_quen >= threshold."""
        return [r for r in self._mat_quen_slide__registry.values() if r.version_num_quen >= min_version_num]

    def export_slide_deck_snapshot_quen(self) -> str:
        """Serialize SlideDeck query_engine registry state as JSON snapshot."""
        mat_quen_slide__rows = [
            {
                "id": r.slide_deck_id,
                "stage": r.materials_quen_stage,
                "version_num": r.version_num_quen,
                "score": r.compute_slide_deck_score_quen(),
            }
            for r in self._mat_quen_slide__registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "query_engine", "entity": "SlideDeck", "rows": mat_quen_slide__rows}, indent=2)

@dataclass
class MaterialsQueryEngineDownloadQuotaRecord:
    """Advanced Query Engine record for DownloadQuota in Materials (MAT)."""
    download_quota_id: str
    materials_quen_stage: str = "UPLOADED"
    byte_size_quen: float = 13.5
    mat_quen_downlo_tags: List[str] = field(default_factory=lambda: ["MAT", "quen", "download_quota"])
    mat_quen_downlo_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_download_quota_score_quen(self, weight: float = 1.53) -> float:
        """Evaluate quen weighted byte_size score for DownloadQuota."""
        mat_quen_downlo_raw = (self.byte_size_quen * weight) + 3.5
        mat_quen_downlo_clamped = max(10.0, min(106.0, mat_quen_downlo_raw))
        return round(mat_quen_downlo_clamped, 4)

    def validate_download_quota_bounds_quen(self) -> Tuple[bool, List[str]]:
        """Verify DownloadQuota query_engine invariants and byte_size bounds [10.0, 106.0]."""
        mat_quen_downlo_issues: List[str] = []
        if not self.download_quota_id:
            mat_quen_downlo_issues.append("MAT-quen-05: missing download_quota_id")
        if self.byte_size_quen < 10.0 or self.byte_size_quen > 106.0:
            mat_quen_downlo_issues.append(f"MAT-quen-05: byte_size={self.byte_size_quen} outside [10.0, 106.0]")
        if self.materials_quen_stage not in MAT_QUERY_ENGINE_STATES:
            mat_quen_downlo_issues.append(f"MAT-quen-05: invalid stage {self.materials_quen_stage}")
        return len(mat_quen_downlo_issues) == 0, mat_quen_downlo_issues


class MaterialsQueryEngineDownloadQuotaProcessor:
    """Advanced Query Engine processor for DownloadQuota within Materials (MAT)."""

    MAT_DOWNLOAD_QUOTA_LIMIT = 106
    MAT_DOWNLOAD_QUOTA_FACTOR = 1.53

    def __init__(self):
        self._mat_quen_downlo_registry: Dict[str, MaterialsQueryEngineDownloadQuotaRecord] = {}
        self._mat_quen_downlo_audit: List[str] = []

    def upsert_download_quota_quen(self, rec_id: str, value: float, stage: str = "UPLOADED") -> MaterialsQueryEngineDownloadQuotaRecord:
        """Create or update DownloadQuota record with byte_size in query_engine."""
        mat_quen_downlo_rec = MaterialsQueryEngineDownloadQuotaRecord(
            download_quota_id=rec_id,
            materials_quen_stage=stage,
            byte_size_quen=float(value),
        )
        self._mat_quen_downlo_registry[rec_id] = mat_quen_downlo_rec
        self._mat_quen_downlo_audit.append(f"MAT:quen:DownloadQuota:{rec_id}={value:.2f}")
        return mat_quen_downlo_rec

    def evaluate_download_quota_cohort(self, mat_quen_downlo_samples: List[float]) -> Dict[str, Any]:
        """Compute DownloadQuota cohort dispersion and z-score outlier count."""
        if not mat_quen_downlo_samples:
            return {"entity": "DownloadQuota", "mode": "zscore_quen", "count": 0, "mean": 0.0, "outliers": 0}
        mat_quen_downlo_scaled = [round((v * self.MAT_DOWNLOAD_QUOTA_FACTOR) + 3.5, 4) for v in mat_quen_downlo_samples]
        mat_quen_downlo_n = len(mat_quen_downlo_scaled)
        mat_quen_downlo_mean = sum(mat_quen_downlo_scaled) / float(mat_quen_downlo_n)
        mat_quen_downlo_var = sum((x - mat_quen_downlo_mean) ** 2 for x in mat_quen_downlo_scaled) / float(mat_quen_downlo_n)
        mat_quen_downlo_std = math.sqrt(mat_quen_downlo_var) or 1e-6
        mat_quen_downlo_outliers = sum(1 for x in mat_quen_downlo_scaled if abs(x - mat_quen_downlo_mean) > 2.0 * mat_quen_downlo_std)
        return {
            "entity": "DownloadQuota",
            "metric": "byte_size",
            "count": mat_quen_downlo_n,
            "mean": round(mat_quen_downlo_mean, 4),
            "std_dev": round(mat_quen_downlo_std, 4),
            "outliers": mat_quen_downlo_outliers,
        }

    def filter_download_quota_above_quen(self, min_byte_size: float = 24.0) -> List[MaterialsQueryEngineDownloadQuotaRecord]:
        """Return DownloadQuota records in query_engine where byte_size_quen >= threshold."""
        return [r for r in self._mat_quen_downlo_registry.values() if r.byte_size_quen >= min_byte_size]

    def export_download_quota_snapshot_quen(self) -> str:
        """Serialize DownloadQuota query_engine registry state as JSON snapshot."""
        mat_quen_downlo_rows = [
            {
                "id": r.download_quota_id,
                "stage": r.materials_quen_stage,
                "byte_size": r.byte_size_quen,
                "score": r.compute_download_quota_score_quen(),
            }
            for r in self._mat_quen_downlo_registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "query_engine", "entity": "DownloadQuota", "rows": mat_quen_downlo_rows}, indent=2)

@dataclass
class MaterialsQueryEngineVersionTagRecord:
    """Advanced Query Engine record for VersionTag in Materials (MAT)."""
    version_tag_id: str
    materials_quen_stage: str = "INDEXED"
    checksum_ops_quen: float = 25.0
    mat_quen_versio_tags: List[str] = field(default_factory=lambda: ["MAT", "quen", "version_tag"])
    mat_quen_versio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_version_tag_score_quen(self, weight: float = 1.7) -> float:
        """Evaluate quen weighted checksum_ops score for VersionTag."""
        mat_quen_versio_raw = (self.checksum_ops_quen * weight) + 4.0
        mat_quen_versio_clamped = max(21.0, min(135.0, mat_quen_versio_raw))
        return round(mat_quen_versio_clamped, 4)

    def validate_version_tag_bounds_quen(self) -> Tuple[bool, List[str]]:
        """Verify VersionTag query_engine invariants and checksum_ops bounds [21.0, 135.0]."""
        mat_quen_versio_issues: List[str] = []
        if not self.version_tag_id:
            mat_quen_versio_issues.append("MAT-quen-06: missing version_tag_id")
        if self.checksum_ops_quen < 21.0 or self.checksum_ops_quen > 135.0:
            mat_quen_versio_issues.append(f"MAT-quen-06: checksum_ops={self.checksum_ops_quen} outside [21.0, 135.0]")
        if self.materials_quen_stage not in MAT_QUERY_ENGINE_STATES:
            mat_quen_versio_issues.append(f"MAT-quen-06: invalid stage {self.materials_quen_stage}")
        return len(mat_quen_versio_issues) == 0, mat_quen_versio_issues


class MaterialsQueryEngineVersionTagProcessor:
    """Advanced Query Engine processor for VersionTag within Materials (MAT)."""

    MAT_VERSION_TAG_LIMIT = 135
    MAT_VERSION_TAG_FACTOR = 1.7

    def __init__(self):
        self._mat_quen_versio_registry: Dict[str, MaterialsQueryEngineVersionTagRecord] = {}
        self._mat_quen_versio_audit: List[str] = []

    def upsert_version_tag_quen(self, rec_id: str, value: float, stage: str = "INDEXED") -> MaterialsQueryEngineVersionTagRecord:
        """Create or update VersionTag record with checksum_ops in query_engine."""
        mat_quen_versio_rec = MaterialsQueryEngineVersionTagRecord(
            version_tag_id=rec_id,
            materials_quen_stage=stage,
            checksum_ops_quen=float(value),
        )
        self._mat_quen_versio_registry[rec_id] = mat_quen_versio_rec
        self._mat_quen_versio_audit.append(f"MAT:quen:VersionTag:{rec_id}={value:.2f}")
        return mat_quen_versio_rec

    def smooth_version_tag_series(self, mat_quen_versio_series: List[float], alpha: float = 0.2) -> Dict[str, Any]:
        """Apply exponential smoothing over VersionTag checksum_ops time series."""
        if not mat_quen_versio_series:
            return {"entity": "VersionTag", "mode": "ema_quen", "ema": 0.0, "slope": 0.0}
        mat_quen_versio_ema = mat_quen_versio_series[0] * self.MAT_VERSION_TAG_FACTOR
        mat_quen_versio_prev = mat_quen_versio_ema
        for mat_quen_versio_pt in mat_quen_versio_series[1:]:
            mat_quen_versio_prev = mat_quen_versio_ema
            mat_quen_versio_adj = (mat_quen_versio_pt * self.MAT_VERSION_TAG_FACTOR) + 4.0
            mat_quen_versio_ema = (alpha * mat_quen_versio_adj) + ((1.0 - alpha) * mat_quen_versio_ema)
        return {
            "entity": "VersionTag",
            "metric": "checksum_ops",
            "ema": round(mat_quen_versio_ema, 4),
            "slope": round(mat_quen_versio_ema - mat_quen_versio_prev, 4),
        }

    def filter_version_tag_above_quen(self, min_checksum_ops: float = 38.5) -> List[MaterialsQueryEngineVersionTagRecord]:
        """Return VersionTag records in query_engine where checksum_ops_quen >= threshold."""
        return [r for r in self._mat_quen_versio_registry.values() if r.checksum_ops_quen >= min_checksum_ops]

    def export_version_tag_snapshot_quen(self) -> str:
        """Serialize VersionTag query_engine registry state as JSON snapshot."""
        mat_quen_versio_rows = [
            {
                "id": r.version_tag_id,
                "stage": r.materials_quen_stage,
                "checksum_ops": r.checksum_ops_quen,
                "score": r.compute_version_tag_score_quen(),
            }
            for r in self._mat_quen_versio_registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "query_engine", "entity": "VersionTag", "rows": mat_quen_versio_rows}, indent=2)
