"""Enterprise LMS Materials: REST API Endpoint Controller.

Domain Code: MAT | Module: materials.rest_controller
Implements request validation, route dispatch, and structured response envelopes for StudyPacket, AssetChecksum, and SnippetBundle.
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

MAT_REST_CONTROLLER_VERSION = "2.6.6"
MAT_REST_CONTROLLER_SEED = 296
MAT_REST_CONTROLLER_STATES = ('UPLOADED', 'INDEXED', 'SHARED', 'DEPRECATED')
MAT_REST_CONTROLLER_METRICS = ('byte_size', 'checksum_ops', 'download_rate', 'version_num')


@dataclass
class MaterialsRestControllerDescriptor:
    """Typed descriptor for Materials StudyPacket (MAT)."""
    materials_uid: str = field(default_factory=lambda: f"MAT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "StudyPacket"
    lifecycle_state: str = "UPLOADED"
    byte_size: float = 0.71
    checksum_ops: float = 2.3
    download_rate: float = 36.0
    version_num: float = 1.2
    labels: List[str] = field(default_factory=lambda: ["materials", "mat", "rest_controller"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_mat(self) -> str:
        """Generate deterministic SHA-256 signature for StudyPacket."""
        raw_str = f"{self.materials_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.byte_size:.4f}|mat_rest_controller_296"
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

class MaterialsRestControllerService:
    """Specialized REST API Endpoint Controller controller for Materials (MAT)."""

    def __init__(self, capacity: int = 396):
        self.capacity = capacity
        self._materials_rest_controller_items: Dict[str, MaterialsRestControllerDescriptor] = {}
        self._materials_rest_controller_events: List[str] = []

    def register_study_packet_mat(self, item: MaterialsRestControllerDescriptor) -> MaterialsRestControllerDescriptor:
        """Register StudyPacket descriptor inside Materials rest_controller."""
        uid = item.materials_uid
        self._materials_rest_controller_items[uid] = item
        self._materials_rest_controller_events.append(f"MAT:REST_CONTROLLER:REG:{uid}")
        return item

    def summarize_asset_checksum_mat(self) -> Dict[str, Any]:
        """Summarize byte_size and checksum_ops across registered AssetChecksum records."""
        items = list(self._materials_rest_controller_items.values())
        if not items:
            return {"domain": "materials", "archetype": "rest_controller", "count": 0, "byte_size_avg": 0.0}
        avg_m0 = sum(getattr(it, "byte_size", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "checksum_ops", 0.0) for it in items) / len(items)
        return {
            "domain": "materials",
            "archetype": "rest_controller",
            "count": len(items),
            "byte_size_avg": round(avg_m0, 4),
            "checksum_ops_avg": round(avg_m1, 4),
        }

@dataclass
class MaterialsRestControllerStudyPacketRecord:
    """REST API Endpoint Controller record for StudyPacket in Materials (MAT)."""
    study_packet_id: str
    materials_reco_stage: str = "UPLOADED"
    byte_size_reco: float = 26.2
    mat_reco_study__tags: List[str] = field(default_factory=lambda: ["MAT", "reco", "study_packet"])
    mat_reco_study__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_study_packet_score_reco(self, weight: float = 1.41) -> float:
        """Evaluate reco weighted byte_size score for StudyPacket."""
        mat_reco_study__raw = (self.byte_size_reco * weight) + 4.2
        mat_reco_study__clamped = max(22.0, min(196.0, mat_reco_study__raw))
        return round(mat_reco_study__clamped, 4)

    def validate_study_packet_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify StudyPacket rest_controller invariants and byte_size bounds [22.0, 196.0]."""
        mat_reco_study__issues: List[str] = []
        if not self.study_packet_id:
            mat_reco_study__issues.append("MAT-reco-01: missing study_packet_id")
        if self.byte_size_reco < 22.0 or self.byte_size_reco > 196.0:
            mat_reco_study__issues.append(f"MAT-reco-01: byte_size={self.byte_size_reco} outside [22.0, 196.0]")
        if self.materials_reco_stage not in MAT_REST_CONTROLLER_STATES:
            mat_reco_study__issues.append(f"MAT-reco-01: invalid stage {self.materials_reco_stage}")
        return len(mat_reco_study__issues) == 0, mat_reco_study__issues


class MaterialsRestControllerStudyPacketProcessor:
    """REST API Endpoint Controller processor for StudyPacket within Materials (MAT)."""

    MAT_STUDY_PACKET_LIMIT = 196
    MAT_STUDY_PACKET_FACTOR = 1.41

    def __init__(self):
        self._mat_reco_study__registry: Dict[str, MaterialsRestControllerStudyPacketRecord] = {}
        self._mat_reco_study__audit: List[str] = []

    def upsert_study_packet_reco(self, rec_id: str, value: float, stage: str = "UPLOADED") -> MaterialsRestControllerStudyPacketRecord:
        """Create or update StudyPacket record with byte_size in rest_controller."""
        mat_reco_study__rec = MaterialsRestControllerStudyPacketRecord(
            study_packet_id=rec_id,
            materials_reco_stage=stage,
            byte_size_reco=float(value),
        )
        self._mat_reco_study__registry[rec_id] = mat_reco_study__rec
        self._mat_reco_study__audit.append(f"MAT:reco:StudyPacket:{rec_id}={value:.2f}")
        return mat_reco_study__rec

    def entropy_study_packet_buckets(self, mat_reco_study__points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for StudyPacket."""
        if not mat_reco_study__points:
            return {"entity": "StudyPacket", "mode": "entropy_reco", "entropy": 0.0, "bins": bins}
        mat_reco_study__lo, mat_reco_study__hi = min(mat_reco_study__points), max(mat_reco_study__points)
        mat_reco_study__span = (mat_reco_study__hi - mat_reco_study__lo) or 1.0
        mat_reco_study__hist = [0] * bins
        for mat_reco_study__p in mat_reco_study__points:
            mat_reco_study__bi = min(bins - 1, int(((mat_reco_study__p - mat_reco_study__lo) / mat_reco_study__span) * bins))
            mat_reco_study__hist[mat_reco_study__bi] += 1
        mat_reco_study__tot = float(len(mat_reco_study__points))
        mat_reco_study__ent = -sum((c / mat_reco_study__tot) * math.log2(c / mat_reco_study__tot) for c in mat_reco_study__hist if c > 0)
        return {
            "entity": "StudyPacket",
            "bins": mat_reco_study__hist,
            "entropy": round(mat_reco_study__ent, 4),
        }

    def filter_study_packet_above_reco(self, min_byte_size: float = 22.0) -> List[MaterialsRestControllerStudyPacketRecord]:
        """Return StudyPacket records in rest_controller where byte_size_reco >= threshold."""
        return [r for r in self._mat_reco_study__registry.values() if r.byte_size_reco >= min_byte_size]

    def export_study_packet_snapshot_reco(self) -> str:
        """Serialize StudyPacket rest_controller registry state as JSON snapshot."""
        mat_reco_study__rows = [
            {
                "id": r.study_packet_id,
                "stage": r.materials_reco_stage,
                "byte_size": r.byte_size_reco,
                "score": r.compute_study_packet_score_reco(),
            }
            for r in self._mat_reco_study__registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "rest_controller", "entity": "StudyPacket", "rows": mat_reco_study__rows}, indent=2)

@dataclass
class MaterialsRestControllerAssetChecksumRecord:
    """REST API Endpoint Controller record for AssetChecksum in Materials (MAT)."""
    asset_checksum_id: str
    materials_reco_stage: str = "INDEXED"
    checksum_ops_reco: float = 8.9
    mat_reco_asset__tags: List[str] = field(default_factory=lambda: ["MAT", "reco", "asset_checksum"])
    mat_reco_asset__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_asset_checksum_score_reco(self, weight: float = 1.58) -> float:
        """Evaluate reco weighted checksum_ops score for AssetChecksum."""
        mat_reco_asset__raw = (self.checksum_ops_reco * weight) + 0.9
        mat_reco_asset__clamped = max(8.0, min(75.0, mat_reco_asset__raw))
        return round(mat_reco_asset__clamped, 4)

    def validate_asset_checksum_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify AssetChecksum rest_controller invariants and checksum_ops bounds [8.0, 75.0]."""
        mat_reco_asset__issues: List[str] = []
        if not self.asset_checksum_id:
            mat_reco_asset__issues.append("MAT-reco-02: missing asset_checksum_id")
        if self.checksum_ops_reco < 8.0 or self.checksum_ops_reco > 75.0:
            mat_reco_asset__issues.append(f"MAT-reco-02: checksum_ops={self.checksum_ops_reco} outside [8.0, 75.0]")
        if self.materials_reco_stage not in MAT_REST_CONTROLLER_STATES:
            mat_reco_asset__issues.append(f"MAT-reco-02: invalid stage {self.materials_reco_stage}")
        return len(mat_reco_asset__issues) == 0, mat_reco_asset__issues


class MaterialsRestControllerAssetChecksumProcessor:
    """REST API Endpoint Controller processor for AssetChecksum within Materials (MAT)."""

    MAT_ASSET_CHECKSUM_LIMIT = 75
    MAT_ASSET_CHECKSUM_FACTOR = 1.58

    def __init__(self):
        self._mat_reco_asset__registry: Dict[str, MaterialsRestControllerAssetChecksumRecord] = {}
        self._mat_reco_asset__audit: List[str] = []

    def upsert_asset_checksum_reco(self, rec_id: str, value: float, stage: str = "INDEXED") -> MaterialsRestControllerAssetChecksumRecord:
        """Create or update AssetChecksum record with checksum_ops in rest_controller."""
        mat_reco_asset__rec = MaterialsRestControllerAssetChecksumRecord(
            asset_checksum_id=rec_id,
            materials_reco_stage=stage,
            checksum_ops_reco=float(value),
        )
        self._mat_reco_asset__registry[rec_id] = mat_reco_asset__rec
        self._mat_reco_asset__audit.append(f"MAT:reco:AssetChecksum:{rec_id}={value:.2f}")
        return mat_reco_asset__rec

    def evaluate_asset_checksum_cohort(self, mat_reco_asset__samples: List[float]) -> Dict[str, Any]:
        """Compute AssetChecksum cohort dispersion and z-score outlier count."""
        if not mat_reco_asset__samples:
            return {"entity": "AssetChecksum", "mode": "zscore_reco", "count": 0, "mean": 0.0, "outliers": 0}
        mat_reco_asset__scaled = [round((v * self.MAT_ASSET_CHECKSUM_FACTOR) + 0.9, 4) for v in mat_reco_asset__samples]
        mat_reco_asset__n = len(mat_reco_asset__scaled)
        mat_reco_asset__mean = sum(mat_reco_asset__scaled) / float(mat_reco_asset__n)
        mat_reco_asset__var = sum((x - mat_reco_asset__mean) ** 2 for x in mat_reco_asset__scaled) / float(mat_reco_asset__n)
        mat_reco_asset__std = math.sqrt(mat_reco_asset__var) or 1e-6
        mat_reco_asset__outliers = sum(1 for x in mat_reco_asset__scaled if abs(x - mat_reco_asset__mean) > 2.0 * mat_reco_asset__std)
        return {
            "entity": "AssetChecksum",
            "metric": "checksum_ops",
            "count": mat_reco_asset__n,
            "mean": round(mat_reco_asset__mean, 4),
            "std_dev": round(mat_reco_asset__std, 4),
            "outliers": mat_reco_asset__outliers,
        }

    def filter_asset_checksum_above_reco(self, min_checksum_ops: float = 11.5) -> List[MaterialsRestControllerAssetChecksumRecord]:
        """Return AssetChecksum records in rest_controller where checksum_ops_reco >= threshold."""
        return [r for r in self._mat_reco_asset__registry.values() if r.checksum_ops_reco >= min_checksum_ops]

    def export_asset_checksum_snapshot_reco(self) -> str:
        """Serialize AssetChecksum rest_controller registry state as JSON snapshot."""
        mat_reco_asset__rows = [
            {
                "id": r.asset_checksum_id,
                "stage": r.materials_reco_stage,
                "checksum_ops": r.checksum_ops_reco,
                "score": r.compute_asset_checksum_score_reco(),
            }
            for r in self._mat_reco_asset__registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "rest_controller", "entity": "AssetChecksum", "rows": mat_reco_asset__rows}, indent=2)

@dataclass
class MaterialsRestControllerSnippetBundleRecord:
    """REST API Endpoint Controller record for SnippetBundle in Materials (MAT)."""
    snippet_bundle_id: str
    materials_reco_stage: str = "SHARED"
    download_rate_reco: float = 21.3
    mat_reco_snippe_tags: List[str] = field(default_factory=lambda: ["MAT", "reco", "snippet_bundle"])
    mat_reco_snippe_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_snippet_bundle_score_reco(self, weight: float = 1.75) -> float:
        """Evaluate reco weighted download_rate score for SnippetBundle."""
        mat_reco_snippe_raw = (self.download_rate_reco * weight) + 2.3
        mat_reco_snippe_clamped = max(19.0, min(104.0, mat_reco_snippe_raw))
        return round(mat_reco_snippe_clamped, 4)

    def validate_snippet_bundle_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify SnippetBundle rest_controller invariants and download_rate bounds [19.0, 104.0]."""
        mat_reco_snippe_issues: List[str] = []
        if not self.snippet_bundle_id:
            mat_reco_snippe_issues.append("MAT-reco-03: missing snippet_bundle_id")
        if self.download_rate_reco < 19.0 or self.download_rate_reco > 104.0:
            mat_reco_snippe_issues.append(f"MAT-reco-03: download_rate={self.download_rate_reco} outside [19.0, 104.0]")
        if self.materials_reco_stage not in MAT_REST_CONTROLLER_STATES:
            mat_reco_snippe_issues.append(f"MAT-reco-03: invalid stage {self.materials_reco_stage}")
        return len(mat_reco_snippe_issues) == 0, mat_reco_snippe_issues


class MaterialsRestControllerSnippetBundleProcessor:
    """REST API Endpoint Controller processor for SnippetBundle within Materials (MAT)."""

    MAT_SNIPPET_BUNDLE_LIMIT = 104
    MAT_SNIPPET_BUNDLE_FACTOR = 1.75

    def __init__(self):
        self._mat_reco_snippe_registry: Dict[str, MaterialsRestControllerSnippetBundleRecord] = {}
        self._mat_reco_snippe_audit: List[str] = []

    def upsert_snippet_bundle_reco(self, rec_id: str, value: float, stage: str = "SHARED") -> MaterialsRestControllerSnippetBundleRecord:
        """Create or update SnippetBundle record with download_rate in rest_controller."""
        mat_reco_snippe_rec = MaterialsRestControllerSnippetBundleRecord(
            snippet_bundle_id=rec_id,
            materials_reco_stage=stage,
            download_rate_reco=float(value),
        )
        self._mat_reco_snippe_registry[rec_id] = mat_reco_snippe_rec
        self._mat_reco_snippe_audit.append(f"MAT:reco:SnippetBundle:{rec_id}={value:.2f}")
        return mat_reco_snippe_rec

    def smooth_snippet_bundle_series(self, mat_reco_snippe_series: List[float], alpha: float = 0.73) -> Dict[str, Any]:
        """Apply exponential smoothing over SnippetBundle download_rate time series."""
        if not mat_reco_snippe_series:
            return {"entity": "SnippetBundle", "mode": "ema_reco", "ema": 0.0, "slope": 0.0}
        mat_reco_snippe_ema = mat_reco_snippe_series[0] * self.MAT_SNIPPET_BUNDLE_FACTOR
        mat_reco_snippe_prev = mat_reco_snippe_ema
        for mat_reco_snippe_pt in mat_reco_snippe_series[1:]:
            mat_reco_snippe_prev = mat_reco_snippe_ema
            mat_reco_snippe_adj = (mat_reco_snippe_pt * self.MAT_SNIPPET_BUNDLE_FACTOR) + 2.3
            mat_reco_snippe_ema = (alpha * mat_reco_snippe_adj) + ((1.0 - alpha) * mat_reco_snippe_ema)
        return {
            "entity": "SnippetBundle",
            "metric": "download_rate",
            "ema": round(mat_reco_snippe_ema, 4),
            "slope": round(mat_reco_snippe_ema - mat_reco_snippe_prev, 4),
        }

    def filter_snippet_bundle_above_reco(self, min_download_rate: float = 26.0) -> List[MaterialsRestControllerSnippetBundleRecord]:
        """Return SnippetBundle records in rest_controller where download_rate_reco >= threshold."""
        return [r for r in self._mat_reco_snippe_registry.values() if r.download_rate_reco >= min_download_rate]

    def export_snippet_bundle_snapshot_reco(self) -> str:
        """Serialize SnippetBundle rest_controller registry state as JSON snapshot."""
        mat_reco_snippe_rows = [
            {
                "id": r.snippet_bundle_id,
                "stage": r.materials_reco_stage,
                "download_rate": r.download_rate_reco,
                "score": r.compute_snippet_bundle_score_reco(),
            }
            for r in self._mat_reco_snippe_registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "rest_controller", "entity": "SnippetBundle", "rows": mat_reco_snippe_rows}, indent=2)

@dataclass
class MaterialsRestControllerSlideDeckRecord:
    """REST API Endpoint Controller record for SlideDeck in Materials (MAT)."""
    slide_deck_id: str
    materials_reco_stage: str = "DEPRECATED"
    version_num_reco: float = 8.7
    mat_reco_slide__tags: List[str] = field(default_factory=lambda: ["MAT", "reco", "slide_deck"])
    mat_reco_slide__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_slide_deck_score_reco(self, weight: float = 1.07) -> float:
        """Evaluate reco weighted version_num score for SlideDeck."""
        mat_reco_slide__raw = (self.version_num_reco * weight) + 3.7
        mat_reco_slide__clamped = max(5.0, min(133.0, mat_reco_slide__raw))
        return round(mat_reco_slide__clamped, 4)

    def validate_slide_deck_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify SlideDeck rest_controller invariants and version_num bounds [5.0, 133.0]."""
        mat_reco_slide__issues: List[str] = []
        if not self.slide_deck_id:
            mat_reco_slide__issues.append("MAT-reco-04: missing slide_deck_id")
        if self.version_num_reco < 5.0 or self.version_num_reco > 133.0:
            mat_reco_slide__issues.append(f"MAT-reco-04: version_num={self.version_num_reco} outside [5.0, 133.0]")
        if self.materials_reco_stage not in MAT_REST_CONTROLLER_STATES:
            mat_reco_slide__issues.append(f"MAT-reco-04: invalid stage {self.materials_reco_stage}")
        return len(mat_reco_slide__issues) == 0, mat_reco_slide__issues


class MaterialsRestControllerSlideDeckProcessor:
    """REST API Endpoint Controller processor for SlideDeck within Materials (MAT)."""

    MAT_SLIDE_DECK_LIMIT = 133
    MAT_SLIDE_DECK_FACTOR = 1.07

    def __init__(self):
        self._mat_reco_slide__registry: Dict[str, MaterialsRestControllerSlideDeckRecord] = {}
        self._mat_reco_slide__audit: List[str] = []

    def upsert_slide_deck_reco(self, rec_id: str, value: float, stage: str = "DEPRECATED") -> MaterialsRestControllerSlideDeckRecord:
        """Create or update SlideDeck record with version_num in rest_controller."""
        mat_reco_slide__rec = MaterialsRestControllerSlideDeckRecord(
            slide_deck_id=rec_id,
            materials_reco_stage=stage,
            version_num_reco=float(value),
        )
        self._mat_reco_slide__registry[rec_id] = mat_reco_slide__rec
        self._mat_reco_slide__audit.append(f"MAT:reco:SlideDeck:{rec_id}={value:.2f}")
        return mat_reco_slide__rec

    def quantiles_slide_deck_band(self, mat_reco_slide__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for SlideDeck version_num."""
        if not mat_reco_slide__values:
            return {"entity": "SlideDeck", "mode": "quantile_reco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        mat_reco_slide__sorted = sorted(round(v * self.MAT_SLIDE_DECK_FACTOR + 3.7, 4) for v in mat_reco_slide__values)
        mat_reco_slide__k = len(mat_reco_slide__sorted) - 1
        mat_reco_slide__p25 = mat_reco_slide__sorted[int(0.25 * mat_reco_slide__k)]
        mat_reco_slide__p50 = mat_reco_slide__sorted[int(0.50 * mat_reco_slide__k)]
        mat_reco_slide__p90 = mat_reco_slide__sorted[int(0.90 * mat_reco_slide__k)]
        return {
            "entity": "SlideDeck",
            "metric": "version_num",
            "p25": mat_reco_slide__p25,
            "p50": mat_reco_slide__p50,
            "p90": mat_reco_slide__p90,
        }

    def filter_slide_deck_above_reco(self, min_version_num: float = 15.5) -> List[MaterialsRestControllerSlideDeckRecord]:
        """Return SlideDeck records in rest_controller where version_num_reco >= threshold."""
        return [r for r in self._mat_reco_slide__registry.values() if r.version_num_reco >= min_version_num]

    def export_slide_deck_snapshot_reco(self) -> str:
        """Serialize SlideDeck rest_controller registry state as JSON snapshot."""
        mat_reco_slide__rows = [
            {
                "id": r.slide_deck_id,
                "stage": r.materials_reco_stage,
                "version_num": r.version_num_reco,
                "score": r.compute_slide_deck_score_reco(),
            }
            for r in self._mat_reco_slide__registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "rest_controller", "entity": "SlideDeck", "rows": mat_reco_slide__rows}, indent=2)

@dataclass
class MaterialsRestControllerDownloadQuotaRecord:
    """REST API Endpoint Controller record for DownloadQuota in Materials (MAT)."""
    download_quota_id: str
    materials_reco_stage: str = "UPLOADED"
    byte_size_reco: float = 16.4
    mat_reco_downlo_tags: List[str] = field(default_factory=lambda: ["MAT", "reco", "download_quota"])
    mat_reco_downlo_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_download_quota_score_reco(self, weight: float = 1.24) -> float:
        """Evaluate reco weighted byte_size score for DownloadQuota."""
        mat_reco_downlo_raw = (self.byte_size_reco * weight) + 0.4
        mat_reco_downlo_clamped = max(16.0, min(162.0, mat_reco_downlo_raw))
        return round(mat_reco_downlo_clamped, 4)

    def validate_download_quota_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify DownloadQuota rest_controller invariants and byte_size bounds [16.0, 162.0]."""
        mat_reco_downlo_issues: List[str] = []
        if not self.download_quota_id:
            mat_reco_downlo_issues.append("MAT-reco-05: missing download_quota_id")
        if self.byte_size_reco < 16.0 or self.byte_size_reco > 162.0:
            mat_reco_downlo_issues.append(f"MAT-reco-05: byte_size={self.byte_size_reco} outside [16.0, 162.0]")
        if self.materials_reco_stage not in MAT_REST_CONTROLLER_STATES:
            mat_reco_downlo_issues.append(f"MAT-reco-05: invalid stage {self.materials_reco_stage}")
        return len(mat_reco_downlo_issues) == 0, mat_reco_downlo_issues


class MaterialsRestControllerDownloadQuotaProcessor:
    """REST API Endpoint Controller processor for DownloadQuota within Materials (MAT)."""

    MAT_DOWNLOAD_QUOTA_LIMIT = 162
    MAT_DOWNLOAD_QUOTA_FACTOR = 1.24

    def __init__(self):
        self._mat_reco_downlo_registry: Dict[str, MaterialsRestControllerDownloadQuotaRecord] = {}
        self._mat_reco_downlo_audit: List[str] = []

    def upsert_download_quota_reco(self, rec_id: str, value: float, stage: str = "UPLOADED") -> MaterialsRestControllerDownloadQuotaRecord:
        """Create or update DownloadQuota record with byte_size in rest_controller."""
        mat_reco_downlo_rec = MaterialsRestControllerDownloadQuotaRecord(
            download_quota_id=rec_id,
            materials_reco_stage=stage,
            byte_size_reco=float(value),
        )
        self._mat_reco_downlo_registry[rec_id] = mat_reco_downlo_rec
        self._mat_reco_downlo_audit.append(f"MAT:reco:DownloadQuota:{rec_id}={value:.2f}")
        return mat_reco_downlo_rec

    def audit_download_quota_drift(self, mat_reco_downlo_obs: List[float]) -> Dict[str, Any]:
        """Evaluate DownloadQuota threshold drift and integrity digest."""
        mat_reco_downlo_breaches = [x for x in mat_reco_downlo_obs if x < 16.0 or x > 162.0]
        mat_reco_downlo_digest_src = f"MAT:reco:DownloadQuota:{len(mat_reco_downlo_obs)}:{len(mat_reco_downlo_breaches)}"
        mat_reco_downlo_digest = hashlib.sha256(mat_reco_downlo_digest_src.encode("utf-8")).hexdigest()[:16]
        mat_reco_downlo_ratio = round(len(mat_reco_downlo_breaches) / float(len(mat_reco_downlo_obs)), 4) if mat_reco_downlo_obs else 0.0
        return {
            "entity": "DownloadQuota",
            "total": len(mat_reco_downlo_obs),
            "breaches": len(mat_reco_downlo_breaches),
            "breach_ratio": mat_reco_downlo_ratio,
            "digest": mat_reco_downlo_digest,
        }

    def filter_download_quota_above_reco(self, min_byte_size: float = 30.0) -> List[MaterialsRestControllerDownloadQuotaRecord]:
        """Return DownloadQuota records in rest_controller where byte_size_reco >= threshold."""
        return [r for r in self._mat_reco_downlo_registry.values() if r.byte_size_reco >= min_byte_size]

    def export_download_quota_snapshot_reco(self) -> str:
        """Serialize DownloadQuota rest_controller registry state as JSON snapshot."""
        mat_reco_downlo_rows = [
            {
                "id": r.download_quota_id,
                "stage": r.materials_reco_stage,
                "byte_size": r.byte_size_reco,
                "score": r.compute_download_quota_score_reco(),
            }
            for r in self._mat_reco_downlo_registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "rest_controller", "entity": "DownloadQuota", "rows": mat_reco_downlo_rows}, indent=2)

@dataclass
class MaterialsRestControllerVersionTagRecord:
    """REST API Endpoint Controller record for VersionTag in Materials (MAT)."""
    version_tag_id: str
    materials_reco_stage: str = "INDEXED"
    checksum_ops_reco: float = 3.8
    mat_reco_versio_tags: List[str] = field(default_factory=lambda: ["MAT", "reco", "version_tag"])
    mat_reco_versio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_version_tag_score_reco(self, weight: float = 1.41) -> float:
        """Evaluate reco weighted checksum_ops score for VersionTag."""
        mat_reco_versio_raw = (self.checksum_ops_reco * weight) + 1.8
        mat_reco_versio_clamped = max(2.0, min(191.0, mat_reco_versio_raw))
        return round(mat_reco_versio_clamped, 4)

    def validate_version_tag_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify VersionTag rest_controller invariants and checksum_ops bounds [2.0, 191.0]."""
        mat_reco_versio_issues: List[str] = []
        if not self.version_tag_id:
            mat_reco_versio_issues.append("MAT-reco-06: missing version_tag_id")
        if self.checksum_ops_reco < 2.0 or self.checksum_ops_reco > 191.0:
            mat_reco_versio_issues.append(f"MAT-reco-06: checksum_ops={self.checksum_ops_reco} outside [2.0, 191.0]")
        if self.materials_reco_stage not in MAT_REST_CONTROLLER_STATES:
            mat_reco_versio_issues.append(f"MAT-reco-06: invalid stage {self.materials_reco_stage}")
        return len(mat_reco_versio_issues) == 0, mat_reco_versio_issues


class MaterialsRestControllerVersionTagProcessor:
    """REST API Endpoint Controller processor for VersionTag within Materials (MAT)."""

    MAT_VERSION_TAG_LIMIT = 191
    MAT_VERSION_TAG_FACTOR = 1.41

    def __init__(self):
        self._mat_reco_versio_registry: Dict[str, MaterialsRestControllerVersionTagRecord] = {}
        self._mat_reco_versio_audit: List[str] = []

    def upsert_version_tag_reco(self, rec_id: str, value: float, stage: str = "INDEXED") -> MaterialsRestControllerVersionTagRecord:
        """Create or update VersionTag record with checksum_ops in rest_controller."""
        mat_reco_versio_rec = MaterialsRestControllerVersionTagRecord(
            version_tag_id=rec_id,
            materials_reco_stage=stage,
            checksum_ops_reco=float(value),
        )
        self._mat_reco_versio_registry[rec_id] = mat_reco_versio_rec
        self._mat_reco_versio_audit.append(f"MAT:reco:VersionTag:{rec_id}={value:.2f}")
        return mat_reco_versio_rec

    def entropy_version_tag_buckets(self, mat_reco_versio_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for VersionTag."""
        if not mat_reco_versio_points:
            return {"entity": "VersionTag", "mode": "entropy_reco", "entropy": 0.0, "bins": bins}
        mat_reco_versio_lo, mat_reco_versio_hi = min(mat_reco_versio_points), max(mat_reco_versio_points)
        mat_reco_versio_span = (mat_reco_versio_hi - mat_reco_versio_lo) or 1.0
        mat_reco_versio_hist = [0] * bins
        for mat_reco_versio_p in mat_reco_versio_points:
            mat_reco_versio_bi = min(bins - 1, int(((mat_reco_versio_p - mat_reco_versio_lo) / mat_reco_versio_span) * bins))
            mat_reco_versio_hist[mat_reco_versio_bi] += 1
        mat_reco_versio_tot = float(len(mat_reco_versio_points))
        mat_reco_versio_ent = -sum((c / mat_reco_versio_tot) * math.log2(c / mat_reco_versio_tot) for c in mat_reco_versio_hist if c > 0)
        return {
            "entity": "VersionTag",
            "bins": mat_reco_versio_hist,
            "entropy": round(mat_reco_versio_ent, 4),
        }

    def filter_version_tag_above_reco(self, min_checksum_ops: float = 19.5) -> List[MaterialsRestControllerVersionTagRecord]:
        """Return VersionTag records in rest_controller where checksum_ops_reco >= threshold."""
        return [r for r in self._mat_reco_versio_registry.values() if r.checksum_ops_reco >= min_checksum_ops]

    def export_version_tag_snapshot_reco(self) -> str:
        """Serialize VersionTag rest_controller registry state as JSON snapshot."""
        mat_reco_versio_rows = [
            {
                "id": r.version_tag_id,
                "stage": r.materials_reco_stage,
                "checksum_ops": r.checksum_ops_reco,
                "score": r.compute_version_tag_score_reco(),
            }
            for r in self._mat_reco_versio_registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "rest_controller", "entity": "VersionTag", "rows": mat_reco_versio_rows}, indent=2)
