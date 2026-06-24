"""Enterprise LMS Materials: Business Invariant Validator.

Domain Code: MAT | Module: materials.validation_pipeline
Implements field range rules, cross-field invariants, and sanitization checks for StudyPacket, AssetChecksum, and SnippetBundle.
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

MAT_VALIDATION_PIPELINE_VERSION = "2.6.1"
MAT_VALIDATION_PIPELINE_SEED = 261
MAT_VALIDATION_PIPELINE_STATES = ('UPLOADED', 'INDEXED', 'SHARED', 'DEPRECATED')
MAT_VALIDATION_PIPELINE_METRICS = ('byte_size', 'checksum_ops', 'download_rate', 'version_num')


@dataclass
class MaterialsValidationPipelineDescriptor:
    """Typed descriptor for Materials StudyPacket (MAT)."""
    materials_uid: str = field(default_factory=lambda: f"MAT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "StudyPacket"
    lifecycle_state: str = "UPLOADED"
    byte_size: float = 0.36
    checksum_ops: float = 2.05
    download_rate: float = 91.0
    version_num: float = 1.1
    labels: List[str] = field(default_factory=lambda: ["materials", "mat", "validation_pipeline"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_mat(self) -> str:
        """Generate deterministic SHA-256 signature for StudyPacket."""
        raw_str = f"{self.materials_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.byte_size:.4f}|mat_validation_pipeline_261"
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

class MaterialsValidationPipelineService:
    """Specialized Business Invariant Validator controller for Materials (MAT)."""

    def __init__(self, capacity: int = 361):
        self.capacity = capacity
        self._materials_validation_pipeline_items: Dict[str, MaterialsValidationPipelineDescriptor] = {}
        self._materials_validation_pipeline_events: List[str] = []

    def register_study_packet_mat(self, item: MaterialsValidationPipelineDescriptor) -> MaterialsValidationPipelineDescriptor:
        """Register StudyPacket descriptor inside Materials validation_pipeline."""
        uid = item.materials_uid
        self._materials_validation_pipeline_items[uid] = item
        self._materials_validation_pipeline_events.append(f"MAT:VALIDATION_PIPELINE:REG:{uid}")
        return item

    def summarize_asset_checksum_mat(self) -> Dict[str, Any]:
        """Summarize byte_size and checksum_ops across registered AssetChecksum records."""
        items = list(self._materials_validation_pipeline_items.values())
        if not items:
            return {"domain": "materials", "archetype": "validation_pipeline", "count": 0, "byte_size_avg": 0.0}
        avg_m0 = sum(getattr(it, "byte_size", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "checksum_ops", 0.0) for it in items) / len(items)
        return {
            "domain": "materials",
            "archetype": "validation_pipeline",
            "count": len(items),
            "byte_size_avg": round(avg_m0, 4),
            "checksum_ops_avg": round(avg_m1, 4),
        }

@dataclass
class MaterialsValidationPipelineStudyPacketRecord:
    """Business Invariant Validator record for StudyPacket in Materials (MAT)."""
    study_packet_id: str
    materials_vapi_stage: str = "UPLOADED"
    byte_size_vapi: float = 15.1
    mat_vapi_study__tags: List[str] = field(default_factory=lambda: ["MAT", "vapi", "study_packet"])
    mat_vapi_study__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_study_packet_score_vapi(self, weight: float = 1.06) -> float:
        """Evaluate vapi weighted byte_size score for StudyPacket."""
        mat_vapi_study__raw = (self.byte_size_vapi * weight) + 3.1
        mat_vapi_study__clamped = max(12.0, min(161.0, mat_vapi_study__raw))
        return round(mat_vapi_study__clamped, 4)

    def validate_study_packet_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify StudyPacket validation_pipeline invariants and byte_size bounds [12.0, 161.0]."""
        mat_vapi_study__issues: List[str] = []
        if not self.study_packet_id:
            mat_vapi_study__issues.append("MAT-vapi-01: missing study_packet_id")
        if self.byte_size_vapi < 12.0 or self.byte_size_vapi > 161.0:
            mat_vapi_study__issues.append(f"MAT-vapi-01: byte_size={self.byte_size_vapi} outside [12.0, 161.0]")
        if self.materials_vapi_stage not in MAT_VALIDATION_PIPELINE_STATES:
            mat_vapi_study__issues.append(f"MAT-vapi-01: invalid stage {self.materials_vapi_stage}")
        return len(mat_vapi_study__issues) == 0, mat_vapi_study__issues


class MaterialsValidationPipelineStudyPacketProcessor:
    """Business Invariant Validator processor for StudyPacket within Materials (MAT)."""

    MAT_STUDY_PACKET_LIMIT = 161
    MAT_STUDY_PACKET_FACTOR = 1.06

    def __init__(self):
        self._mat_vapi_study__registry: Dict[str, MaterialsValidationPipelineStudyPacketRecord] = {}
        self._mat_vapi_study__audit: List[str] = []

    def upsert_study_packet_vapi(self, rec_id: str, value: float, stage: str = "UPLOADED") -> MaterialsValidationPipelineStudyPacketRecord:
        """Create or update StudyPacket record with byte_size in validation_pipeline."""
        mat_vapi_study__rec = MaterialsValidationPipelineStudyPacketRecord(
            study_packet_id=rec_id,
            materials_vapi_stage=stage,
            byte_size_vapi=float(value),
        )
        self._mat_vapi_study__registry[rec_id] = mat_vapi_study__rec
        self._mat_vapi_study__audit.append(f"MAT:vapi:StudyPacket:{rec_id}={value:.2f}")
        return mat_vapi_study__rec

    def entropy_study_packet_buckets(self, mat_vapi_study__points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for StudyPacket."""
        if not mat_vapi_study__points:
            return {"entity": "StudyPacket", "mode": "entropy_vapi", "entropy": 0.0, "bins": bins}
        mat_vapi_study__lo, mat_vapi_study__hi = min(mat_vapi_study__points), max(mat_vapi_study__points)
        mat_vapi_study__span = (mat_vapi_study__hi - mat_vapi_study__lo) or 1.0
        mat_vapi_study__hist = [0] * bins
        for mat_vapi_study__p in mat_vapi_study__points:
            mat_vapi_study__bi = min(bins - 1, int(((mat_vapi_study__p - mat_vapi_study__lo) / mat_vapi_study__span) * bins))
            mat_vapi_study__hist[mat_vapi_study__bi] += 1
        mat_vapi_study__tot = float(len(mat_vapi_study__points))
        mat_vapi_study__ent = -sum((c / mat_vapi_study__tot) * math.log2(c / mat_vapi_study__tot) for c in mat_vapi_study__hist if c > 0)
        return {
            "entity": "StudyPacket",
            "bins": mat_vapi_study__hist,
            "entropy": round(mat_vapi_study__ent, 4),
        }

    def filter_study_packet_above_vapi(self, min_byte_size: float = 12.0) -> List[MaterialsValidationPipelineStudyPacketRecord]:
        """Return StudyPacket records in validation_pipeline where byte_size_vapi >= threshold."""
        return [r for r in self._mat_vapi_study__registry.values() if r.byte_size_vapi >= min_byte_size]

    def export_study_packet_snapshot_vapi(self) -> str:
        """Serialize StudyPacket validation_pipeline registry state as JSON snapshot."""
        mat_vapi_study__rows = [
            {
                "id": r.study_packet_id,
                "stage": r.materials_vapi_stage,
                "byte_size": r.byte_size_vapi,
                "score": r.compute_study_packet_score_vapi(),
            }
            for r in self._mat_vapi_study__registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "validation_pipeline", "entity": "StudyPacket", "rows": mat_vapi_study__rows}, indent=2)

@dataclass
class MaterialsValidationPipelineAssetChecksumRecord:
    """Business Invariant Validator record for AssetChecksum in Materials (MAT)."""
    asset_checksum_id: str
    materials_vapi_stage: str = "INDEXED"
    checksum_ops_vapi: float = 24.0
    mat_vapi_asset__tags: List[str] = field(default_factory=lambda: ["MAT", "vapi", "asset_checksum"])
    mat_vapi_asset__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_asset_checksum_score_vapi(self, weight: float = 1.23) -> float:
        """Evaluate vapi weighted checksum_ops score for AssetChecksum."""
        mat_vapi_asset__raw = (self.checksum_ops_vapi * weight) + 1.0
        mat_vapi_asset__clamped = max(23.0, min(190.0, mat_vapi_asset__raw))
        return round(mat_vapi_asset__clamped, 4)

    def validate_asset_checksum_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify AssetChecksum validation_pipeline invariants and checksum_ops bounds [23.0, 190.0]."""
        mat_vapi_asset__issues: List[str] = []
        if not self.asset_checksum_id:
            mat_vapi_asset__issues.append("MAT-vapi-02: missing asset_checksum_id")
        if self.checksum_ops_vapi < 23.0 or self.checksum_ops_vapi > 190.0:
            mat_vapi_asset__issues.append(f"MAT-vapi-02: checksum_ops={self.checksum_ops_vapi} outside [23.0, 190.0]")
        if self.materials_vapi_stage not in MAT_VALIDATION_PIPELINE_STATES:
            mat_vapi_asset__issues.append(f"MAT-vapi-02: invalid stage {self.materials_vapi_stage}")
        return len(mat_vapi_asset__issues) == 0, mat_vapi_asset__issues


class MaterialsValidationPipelineAssetChecksumProcessor:
    """Business Invariant Validator processor for AssetChecksum within Materials (MAT)."""

    MAT_ASSET_CHECKSUM_LIMIT = 190
    MAT_ASSET_CHECKSUM_FACTOR = 1.23

    def __init__(self):
        self._mat_vapi_asset__registry: Dict[str, MaterialsValidationPipelineAssetChecksumRecord] = {}
        self._mat_vapi_asset__audit: List[str] = []

    def upsert_asset_checksum_vapi(self, rec_id: str, value: float, stage: str = "INDEXED") -> MaterialsValidationPipelineAssetChecksumRecord:
        """Create or update AssetChecksum record with checksum_ops in validation_pipeline."""
        mat_vapi_asset__rec = MaterialsValidationPipelineAssetChecksumRecord(
            asset_checksum_id=rec_id,
            materials_vapi_stage=stage,
            checksum_ops_vapi=float(value),
        )
        self._mat_vapi_asset__registry[rec_id] = mat_vapi_asset__rec
        self._mat_vapi_asset__audit.append(f"MAT:vapi:AssetChecksum:{rec_id}={value:.2f}")
        return mat_vapi_asset__rec

    def evaluate_asset_checksum_cohort(self, mat_vapi_asset__samples: List[float]) -> Dict[str, Any]:
        """Compute AssetChecksum cohort dispersion and z-score outlier count."""
        if not mat_vapi_asset__samples:
            return {"entity": "AssetChecksum", "mode": "zscore_vapi", "count": 0, "mean": 0.0, "outliers": 0}
        mat_vapi_asset__scaled = [round((v * self.MAT_ASSET_CHECKSUM_FACTOR) + 1.0, 4) for v in mat_vapi_asset__samples]
        mat_vapi_asset__n = len(mat_vapi_asset__scaled)
        mat_vapi_asset__mean = sum(mat_vapi_asset__scaled) / float(mat_vapi_asset__n)
        mat_vapi_asset__var = sum((x - mat_vapi_asset__mean) ** 2 for x in mat_vapi_asset__scaled) / float(mat_vapi_asset__n)
        mat_vapi_asset__std = math.sqrt(mat_vapi_asset__var) or 1e-6
        mat_vapi_asset__outliers = sum(1 for x in mat_vapi_asset__scaled if abs(x - mat_vapi_asset__mean) > 2.0 * mat_vapi_asset__std)
        return {
            "entity": "AssetChecksum",
            "metric": "checksum_ops",
            "count": mat_vapi_asset__n,
            "mean": round(mat_vapi_asset__mean, 4),
            "std_dev": round(mat_vapi_asset__std, 4),
            "outliers": mat_vapi_asset__outliers,
        }

    def filter_asset_checksum_above_vapi(self, min_checksum_ops: float = 26.5) -> List[MaterialsValidationPipelineAssetChecksumRecord]:
        """Return AssetChecksum records in validation_pipeline where checksum_ops_vapi >= threshold."""
        return [r for r in self._mat_vapi_asset__registry.values() if r.checksum_ops_vapi >= min_checksum_ops]

    def export_asset_checksum_snapshot_vapi(self) -> str:
        """Serialize AssetChecksum validation_pipeline registry state as JSON snapshot."""
        mat_vapi_asset__rows = [
            {
                "id": r.asset_checksum_id,
                "stage": r.materials_vapi_stage,
                "checksum_ops": r.checksum_ops_vapi,
                "score": r.compute_asset_checksum_score_vapi(),
            }
            for r in self._mat_vapi_asset__registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "validation_pipeline", "entity": "AssetChecksum", "rows": mat_vapi_asset__rows}, indent=2)

@dataclass
class MaterialsValidationPipelineSnippetBundleRecord:
    """Business Invariant Validator record for SnippetBundle in Materials (MAT)."""
    snippet_bundle_id: str
    materials_vapi_stage: str = "SHARED"
    download_rate_vapi: float = 12.6
    mat_vapi_snippe_tags: List[str] = field(default_factory=lambda: ["MAT", "vapi", "snippet_bundle"])
    mat_vapi_snippe_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_snippet_bundle_score_vapi(self, weight: float = 1.4) -> float:
        """Evaluate vapi weighted download_rate score for SnippetBundle."""
        mat_vapi_snippe_raw = (self.download_rate_vapi * weight) + 3.6
        mat_vapi_snippe_clamped = max(9.0, min(69.0, mat_vapi_snippe_raw))
        return round(mat_vapi_snippe_clamped, 4)

    def validate_snippet_bundle_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify SnippetBundle validation_pipeline invariants and download_rate bounds [9.0, 69.0]."""
        mat_vapi_snippe_issues: List[str] = []
        if not self.snippet_bundle_id:
            mat_vapi_snippe_issues.append("MAT-vapi-03: missing snippet_bundle_id")
        if self.download_rate_vapi < 9.0 or self.download_rate_vapi > 69.0:
            mat_vapi_snippe_issues.append(f"MAT-vapi-03: download_rate={self.download_rate_vapi} outside [9.0, 69.0]")
        if self.materials_vapi_stage not in MAT_VALIDATION_PIPELINE_STATES:
            mat_vapi_snippe_issues.append(f"MAT-vapi-03: invalid stage {self.materials_vapi_stage}")
        return len(mat_vapi_snippe_issues) == 0, mat_vapi_snippe_issues


class MaterialsValidationPipelineSnippetBundleProcessor:
    """Business Invariant Validator processor for SnippetBundle within Materials (MAT)."""

    MAT_SNIPPET_BUNDLE_LIMIT = 69
    MAT_SNIPPET_BUNDLE_FACTOR = 1.4

    def __init__(self):
        self._mat_vapi_snippe_registry: Dict[str, MaterialsValidationPipelineSnippetBundleRecord] = {}
        self._mat_vapi_snippe_audit: List[str] = []

    def upsert_snippet_bundle_vapi(self, rec_id: str, value: float, stage: str = "SHARED") -> MaterialsValidationPipelineSnippetBundleRecord:
        """Create or update SnippetBundle record with download_rate in validation_pipeline."""
        mat_vapi_snippe_rec = MaterialsValidationPipelineSnippetBundleRecord(
            snippet_bundle_id=rec_id,
            materials_vapi_stage=stage,
            download_rate_vapi=float(value),
        )
        self._mat_vapi_snippe_registry[rec_id] = mat_vapi_snippe_rec
        self._mat_vapi_snippe_audit.append(f"MAT:vapi:SnippetBundle:{rec_id}={value:.2f}")
        return mat_vapi_snippe_rec

    def smooth_snippet_bundle_series(self, mat_vapi_snippe_series: List[float], alpha: float = 0.38) -> Dict[str, Any]:
        """Apply exponential smoothing over SnippetBundle download_rate time series."""
        if not mat_vapi_snippe_series:
            return {"entity": "SnippetBundle", "mode": "ema_vapi", "ema": 0.0, "slope": 0.0}
        mat_vapi_snippe_ema = mat_vapi_snippe_series[0] * self.MAT_SNIPPET_BUNDLE_FACTOR
        mat_vapi_snippe_prev = mat_vapi_snippe_ema
        for mat_vapi_snippe_pt in mat_vapi_snippe_series[1:]:
            mat_vapi_snippe_prev = mat_vapi_snippe_ema
            mat_vapi_snippe_adj = (mat_vapi_snippe_pt * self.MAT_SNIPPET_BUNDLE_FACTOR) + 3.6
            mat_vapi_snippe_ema = (alpha * mat_vapi_snippe_adj) + ((1.0 - alpha) * mat_vapi_snippe_ema)
        return {
            "entity": "SnippetBundle",
            "metric": "download_rate",
            "ema": round(mat_vapi_snippe_ema, 4),
            "slope": round(mat_vapi_snippe_ema - mat_vapi_snippe_prev, 4),
        }

    def filter_snippet_bundle_above_vapi(self, min_download_rate: float = 16.0) -> List[MaterialsValidationPipelineSnippetBundleRecord]:
        """Return SnippetBundle records in validation_pipeline where download_rate_vapi >= threshold."""
        return [r for r in self._mat_vapi_snippe_registry.values() if r.download_rate_vapi >= min_download_rate]

    def export_snippet_bundle_snapshot_vapi(self) -> str:
        """Serialize SnippetBundle validation_pipeline registry state as JSON snapshot."""
        mat_vapi_snippe_rows = [
            {
                "id": r.snippet_bundle_id,
                "stage": r.materials_vapi_stage,
                "download_rate": r.download_rate_vapi,
                "score": r.compute_snippet_bundle_score_vapi(),
            }
            for r in self._mat_vapi_snippe_registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "validation_pipeline", "entity": "SnippetBundle", "rows": mat_vapi_snippe_rows}, indent=2)

@dataclass
class MaterialsValidationPipelineSlideDeckRecord:
    """Business Invariant Validator record for SlideDeck in Materials (MAT)."""
    slide_deck_id: str
    materials_vapi_stage: str = "DEPRECATED"
    version_num_vapi: float = 21.5
    mat_vapi_slide__tags: List[str] = field(default_factory=lambda: ["MAT", "vapi", "slide_deck"])
    mat_vapi_slide__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_slide_deck_score_vapi(self, weight: float = 1.57) -> float:
        """Evaluate vapi weighted version_num score for SlideDeck."""
        mat_vapi_slide__raw = (self.version_num_vapi * weight) + 1.5
        mat_vapi_slide__clamped = max(20.0, min(98.0, mat_vapi_slide__raw))
        return round(mat_vapi_slide__clamped, 4)

    def validate_slide_deck_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify SlideDeck validation_pipeline invariants and version_num bounds [20.0, 98.0]."""
        mat_vapi_slide__issues: List[str] = []
        if not self.slide_deck_id:
            mat_vapi_slide__issues.append("MAT-vapi-04: missing slide_deck_id")
        if self.version_num_vapi < 20.0 or self.version_num_vapi > 98.0:
            mat_vapi_slide__issues.append(f"MAT-vapi-04: version_num={self.version_num_vapi} outside [20.0, 98.0]")
        if self.materials_vapi_stage not in MAT_VALIDATION_PIPELINE_STATES:
            mat_vapi_slide__issues.append(f"MAT-vapi-04: invalid stage {self.materials_vapi_stage}")
        return len(mat_vapi_slide__issues) == 0, mat_vapi_slide__issues


class MaterialsValidationPipelineSlideDeckProcessor:
    """Business Invariant Validator processor for SlideDeck within Materials (MAT)."""

    MAT_SLIDE_DECK_LIMIT = 98
    MAT_SLIDE_DECK_FACTOR = 1.57

    def __init__(self):
        self._mat_vapi_slide__registry: Dict[str, MaterialsValidationPipelineSlideDeckRecord] = {}
        self._mat_vapi_slide__audit: List[str] = []

    def upsert_slide_deck_vapi(self, rec_id: str, value: float, stage: str = "DEPRECATED") -> MaterialsValidationPipelineSlideDeckRecord:
        """Create or update SlideDeck record with version_num in validation_pipeline."""
        mat_vapi_slide__rec = MaterialsValidationPipelineSlideDeckRecord(
            slide_deck_id=rec_id,
            materials_vapi_stage=stage,
            version_num_vapi=float(value),
        )
        self._mat_vapi_slide__registry[rec_id] = mat_vapi_slide__rec
        self._mat_vapi_slide__audit.append(f"MAT:vapi:SlideDeck:{rec_id}={value:.2f}")
        return mat_vapi_slide__rec

    def quantiles_slide_deck_band(self, mat_vapi_slide__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for SlideDeck version_num."""
        if not mat_vapi_slide__values:
            return {"entity": "SlideDeck", "mode": "quantile_vapi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        mat_vapi_slide__sorted = sorted(round(v * self.MAT_SLIDE_DECK_FACTOR + 1.5, 4) for v in mat_vapi_slide__values)
        mat_vapi_slide__k = len(mat_vapi_slide__sorted) - 1
        mat_vapi_slide__p25 = mat_vapi_slide__sorted[int(0.25 * mat_vapi_slide__k)]
        mat_vapi_slide__p50 = mat_vapi_slide__sorted[int(0.50 * mat_vapi_slide__k)]
        mat_vapi_slide__p90 = mat_vapi_slide__sorted[int(0.90 * mat_vapi_slide__k)]
        return {
            "entity": "SlideDeck",
            "metric": "version_num",
            "p25": mat_vapi_slide__p25,
            "p50": mat_vapi_slide__p50,
            "p90": mat_vapi_slide__p90,
        }

    def filter_slide_deck_above_vapi(self, min_version_num: float = 30.5) -> List[MaterialsValidationPipelineSlideDeckRecord]:
        """Return SlideDeck records in validation_pipeline where version_num_vapi >= threshold."""
        return [r for r in self._mat_vapi_slide__registry.values() if r.version_num_vapi >= min_version_num]

    def export_slide_deck_snapshot_vapi(self) -> str:
        """Serialize SlideDeck validation_pipeline registry state as JSON snapshot."""
        mat_vapi_slide__rows = [
            {
                "id": r.slide_deck_id,
                "stage": r.materials_vapi_stage,
                "version_num": r.version_num_vapi,
                "score": r.compute_slide_deck_score_vapi(),
            }
            for r in self._mat_vapi_slide__registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "validation_pipeline", "entity": "SlideDeck", "rows": mat_vapi_slide__rows}, indent=2)

@dataclass
class MaterialsValidationPipelineDownloadQuotaRecord:
    """Business Invariant Validator record for DownloadQuota in Materials (MAT)."""
    download_quota_id: str
    materials_vapi_stage: str = "UPLOADED"
    byte_size_vapi: float = 10.1
    mat_vapi_downlo_tags: List[str] = field(default_factory=lambda: ["MAT", "vapi", "download_quota"])
    mat_vapi_downlo_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_download_quota_score_vapi(self, weight: float = 1.74) -> float:
        """Evaluate vapi weighted byte_size score for DownloadQuota."""
        mat_vapi_downlo_raw = (self.byte_size_vapi * weight) + 4.1
        mat_vapi_downlo_clamped = max(6.0, min(127.0, mat_vapi_downlo_raw))
        return round(mat_vapi_downlo_clamped, 4)

    def validate_download_quota_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify DownloadQuota validation_pipeline invariants and byte_size bounds [6.0, 127.0]."""
        mat_vapi_downlo_issues: List[str] = []
        if not self.download_quota_id:
            mat_vapi_downlo_issues.append("MAT-vapi-05: missing download_quota_id")
        if self.byte_size_vapi < 6.0 or self.byte_size_vapi > 127.0:
            mat_vapi_downlo_issues.append(f"MAT-vapi-05: byte_size={self.byte_size_vapi} outside [6.0, 127.0]")
        if self.materials_vapi_stage not in MAT_VALIDATION_PIPELINE_STATES:
            mat_vapi_downlo_issues.append(f"MAT-vapi-05: invalid stage {self.materials_vapi_stage}")
        return len(mat_vapi_downlo_issues) == 0, mat_vapi_downlo_issues


class MaterialsValidationPipelineDownloadQuotaProcessor:
    """Business Invariant Validator processor for DownloadQuota within Materials (MAT)."""

    MAT_DOWNLOAD_QUOTA_LIMIT = 127
    MAT_DOWNLOAD_QUOTA_FACTOR = 1.74

    def __init__(self):
        self._mat_vapi_downlo_registry: Dict[str, MaterialsValidationPipelineDownloadQuotaRecord] = {}
        self._mat_vapi_downlo_audit: List[str] = []

    def upsert_download_quota_vapi(self, rec_id: str, value: float, stage: str = "UPLOADED") -> MaterialsValidationPipelineDownloadQuotaRecord:
        """Create or update DownloadQuota record with byte_size in validation_pipeline."""
        mat_vapi_downlo_rec = MaterialsValidationPipelineDownloadQuotaRecord(
            download_quota_id=rec_id,
            materials_vapi_stage=stage,
            byte_size_vapi=float(value),
        )
        self._mat_vapi_downlo_registry[rec_id] = mat_vapi_downlo_rec
        self._mat_vapi_downlo_audit.append(f"MAT:vapi:DownloadQuota:{rec_id}={value:.2f}")
        return mat_vapi_downlo_rec

    def audit_download_quota_drift(self, mat_vapi_downlo_obs: List[float]) -> Dict[str, Any]:
        """Evaluate DownloadQuota threshold drift and integrity digest."""
        mat_vapi_downlo_breaches = [x for x in mat_vapi_downlo_obs if x < 6.0 or x > 127.0]
        mat_vapi_downlo_digest_src = f"MAT:vapi:DownloadQuota:{len(mat_vapi_downlo_obs)}:{len(mat_vapi_downlo_breaches)}"
        mat_vapi_downlo_digest = hashlib.sha256(mat_vapi_downlo_digest_src.encode("utf-8")).hexdigest()[:16]
        mat_vapi_downlo_ratio = round(len(mat_vapi_downlo_breaches) / float(len(mat_vapi_downlo_obs)), 4) if mat_vapi_downlo_obs else 0.0
        return {
            "entity": "DownloadQuota",
            "total": len(mat_vapi_downlo_obs),
            "breaches": len(mat_vapi_downlo_breaches),
            "breach_ratio": mat_vapi_downlo_ratio,
            "digest": mat_vapi_downlo_digest,
        }

    def filter_download_quota_above_vapi(self, min_byte_size: float = 20.0) -> List[MaterialsValidationPipelineDownloadQuotaRecord]:
        """Return DownloadQuota records in validation_pipeline where byte_size_vapi >= threshold."""
        return [r for r in self._mat_vapi_downlo_registry.values() if r.byte_size_vapi >= min_byte_size]

    def export_download_quota_snapshot_vapi(self) -> str:
        """Serialize DownloadQuota validation_pipeline registry state as JSON snapshot."""
        mat_vapi_downlo_rows = [
            {
                "id": r.download_quota_id,
                "stage": r.materials_vapi_stage,
                "byte_size": r.byte_size_vapi,
                "score": r.compute_download_quota_score_vapi(),
            }
            for r in self._mat_vapi_downlo_registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "validation_pipeline", "entity": "DownloadQuota", "rows": mat_vapi_downlo_rows}, indent=2)

@dataclass
class MaterialsValidationPipelineVersionTagRecord:
    """Business Invariant Validator record for VersionTag in Materials (MAT)."""
    version_tag_id: str
    materials_vapi_stage: str = "INDEXED"
    checksum_ops_vapi: float = 19.0
    mat_vapi_versio_tags: List[str] = field(default_factory=lambda: ["MAT", "vapi", "version_tag"])
    mat_vapi_versio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_version_tag_score_vapi(self, weight: float = 1.06) -> float:
        """Evaluate vapi weighted checksum_ops score for VersionTag."""
        mat_vapi_versio_raw = (self.checksum_ops_vapi * weight) + 2.0
        mat_vapi_versio_clamped = max(17.0, min(156.0, mat_vapi_versio_raw))
        return round(mat_vapi_versio_clamped, 4)

    def validate_version_tag_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify VersionTag validation_pipeline invariants and checksum_ops bounds [17.0, 156.0]."""
        mat_vapi_versio_issues: List[str] = []
        if not self.version_tag_id:
            mat_vapi_versio_issues.append("MAT-vapi-06: missing version_tag_id")
        if self.checksum_ops_vapi < 17.0 or self.checksum_ops_vapi > 156.0:
            mat_vapi_versio_issues.append(f"MAT-vapi-06: checksum_ops={self.checksum_ops_vapi} outside [17.0, 156.0]")
        if self.materials_vapi_stage not in MAT_VALIDATION_PIPELINE_STATES:
            mat_vapi_versio_issues.append(f"MAT-vapi-06: invalid stage {self.materials_vapi_stage}")
        return len(mat_vapi_versio_issues) == 0, mat_vapi_versio_issues


class MaterialsValidationPipelineVersionTagProcessor:
    """Business Invariant Validator processor for VersionTag within Materials (MAT)."""

    MAT_VERSION_TAG_LIMIT = 156
    MAT_VERSION_TAG_FACTOR = 1.06

    def __init__(self):
        self._mat_vapi_versio_registry: Dict[str, MaterialsValidationPipelineVersionTagRecord] = {}
        self._mat_vapi_versio_audit: List[str] = []

    def upsert_version_tag_vapi(self, rec_id: str, value: float, stage: str = "INDEXED") -> MaterialsValidationPipelineVersionTagRecord:
        """Create or update VersionTag record with checksum_ops in validation_pipeline."""
        mat_vapi_versio_rec = MaterialsValidationPipelineVersionTagRecord(
            version_tag_id=rec_id,
            materials_vapi_stage=stage,
            checksum_ops_vapi=float(value),
        )
        self._mat_vapi_versio_registry[rec_id] = mat_vapi_versio_rec
        self._mat_vapi_versio_audit.append(f"MAT:vapi:VersionTag:{rec_id}={value:.2f}")
        return mat_vapi_versio_rec

    def entropy_version_tag_buckets(self, mat_vapi_versio_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for VersionTag."""
        if not mat_vapi_versio_points:
            return {"entity": "VersionTag", "mode": "entropy_vapi", "entropy": 0.0, "bins": bins}
        mat_vapi_versio_lo, mat_vapi_versio_hi = min(mat_vapi_versio_points), max(mat_vapi_versio_points)
        mat_vapi_versio_span = (mat_vapi_versio_hi - mat_vapi_versio_lo) or 1.0
        mat_vapi_versio_hist = [0] * bins
        for mat_vapi_versio_p in mat_vapi_versio_points:
            mat_vapi_versio_bi = min(bins - 1, int(((mat_vapi_versio_p - mat_vapi_versio_lo) / mat_vapi_versio_span) * bins))
            mat_vapi_versio_hist[mat_vapi_versio_bi] += 1
        mat_vapi_versio_tot = float(len(mat_vapi_versio_points))
        mat_vapi_versio_ent = -sum((c / mat_vapi_versio_tot) * math.log2(c / mat_vapi_versio_tot) for c in mat_vapi_versio_hist if c > 0)
        return {
            "entity": "VersionTag",
            "bins": mat_vapi_versio_hist,
            "entropy": round(mat_vapi_versio_ent, 4),
        }

    def filter_version_tag_above_vapi(self, min_checksum_ops: float = 34.5) -> List[MaterialsValidationPipelineVersionTagRecord]:
        """Return VersionTag records in validation_pipeline where checksum_ops_vapi >= threshold."""
        return [r for r in self._mat_vapi_versio_registry.values() if r.checksum_ops_vapi >= min_checksum_ops]

    def export_version_tag_snapshot_vapi(self) -> str:
        """Serialize VersionTag validation_pipeline registry state as JSON snapshot."""
        mat_vapi_versio_rows = [
            {
                "id": r.version_tag_id,
                "stage": r.materials_vapi_stage,
                "checksum_ops": r.checksum_ops_vapi,
                "score": r.compute_version_tag_score_vapi(),
            }
            for r in self._mat_vapi_versio_registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "validation_pipeline", "entity": "VersionTag", "rows": mat_vapi_versio_rows}, indent=2)
