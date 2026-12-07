"""Enterprise LMS Materials: Analytical Report Aggregator.

Domain Code: MAT | Module: materials.report_aggregator
Implements quantile statistics, windowed rollups, and KPI summarization for StudyPacket, AssetChecksum, and SnippetBundle.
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

MAT_REPORT_AGGREGATOR_VERSION = "2.6.5"
MAT_REPORT_AGGREGATOR_SEED = 275
MAT_REPORT_AGGREGATOR_STATES = ('UPLOADED', 'INDEXED', 'SHARED', 'DEPRECATED')
MAT_REPORT_AGGREGATOR_METRICS = ('byte_size', 'checksum_ops', 'download_rate', 'version_num')


@dataclass
class MaterialsReportAggregatorDescriptor:
    """Typed descriptor for Materials StudyPacket (MAT)."""
    materials_uid: str = field(default_factory=lambda: f"MAT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "StudyPacket"
    lifecycle_state: str = "UPLOADED"
    byte_size: float = 0.5
    checksum_ops: float = 1.25
    download_rate: float = 15.0
    version_num: float = 0.8
    labels: List[str] = field(default_factory=lambda: ["materials", "mat", "report_aggregator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_mat(self) -> str:
        """Generate deterministic SHA-256 signature for StudyPacket."""
        raw_str = f"{self.materials_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.byte_size:.4f}|mat_report_aggregator_275"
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

class MaterialsReportAggregatorService:
    """Specialized Analytical Report Aggregator controller for Materials (MAT)."""

    def __init__(self, capacity: int = 375):
        self.capacity = capacity
        self._materials_report_aggregator_items: Dict[str, MaterialsReportAggregatorDescriptor] = {}
        self._materials_report_aggregator_events: List[str] = []

    def register_study_packet_mat(self, item: MaterialsReportAggregatorDescriptor) -> MaterialsReportAggregatorDescriptor:
        """Register StudyPacket descriptor inside Materials report_aggregator."""
        uid = item.materials_uid
        self._materials_report_aggregator_items[uid] = item
        self._materials_report_aggregator_events.append(f"MAT:REPORT_AGGREGATOR:REG:{uid}")
        return item

    def summarize_asset_checksum_mat(self) -> Dict[str, Any]:
        """Summarize byte_size and checksum_ops across registered AssetChecksum records."""
        items = list(self._materials_report_aggregator_items.values())
        if not items:
            return {"domain": "materials", "archetype": "report_aggregator", "count": 0, "byte_size_avg": 0.0}
        avg_m0 = sum(getattr(it, "byte_size", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "checksum_ops", 0.0) for it in items) / len(items)
        return {
            "domain": "materials",
            "archetype": "report_aggregator",
            "count": len(items),
            "byte_size_avg": round(avg_m0, 4),
            "checksum_ops_avg": round(avg_m1, 4),
        }

@dataclass
class MaterialsReportAggregatorStudyPacketRecord:
    """Analytical Report Aggregator record for StudyPacket in Materials (MAT)."""
    study_packet_id: str
    materials_reag_stage: str = "UPLOADED"
    byte_size_reag: float = 3.6
    mat_reag_study__tags: List[str] = field(default_factory=lambda: ["MAT", "reag", "study_packet"])
    mat_reag_study__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_study_packet_score_reag(self, weight: float = 1.2) -> float:
        """Evaluate reag weighted byte_size score for StudyPacket."""
        mat_reag_study__raw = (self.byte_size_reag * weight) + 2.6
        mat_reag_study__clamped = max(1.0, min(175.0, mat_reag_study__raw))
        return round(mat_reag_study__clamped, 4)

    def validate_study_packet_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify StudyPacket report_aggregator invariants and byte_size bounds [1.0, 175.0]."""
        mat_reag_study__issues: List[str] = []
        if not self.study_packet_id:
            mat_reag_study__issues.append("MAT-reag-01: missing study_packet_id")
        if self.byte_size_reag < 1.0 or self.byte_size_reag > 175.0:
            mat_reag_study__issues.append(f"MAT-reag-01: byte_size={self.byte_size_reag} outside [1.0, 175.0]")
        if self.materials_reag_stage not in MAT_REPORT_AGGREGATOR_STATES:
            mat_reag_study__issues.append(f"MAT-reag-01: invalid stage {self.materials_reag_stage}")
        return len(mat_reag_study__issues) == 0, mat_reag_study__issues


class MaterialsReportAggregatorStudyPacketProcessor:
    """Analytical Report Aggregator processor for StudyPacket within Materials (MAT)."""

    MAT_STUDY_PACKET_LIMIT = 175
    MAT_STUDY_PACKET_FACTOR = 1.2

    def __init__(self):
        self._mat_reag_study__registry: Dict[str, MaterialsReportAggregatorStudyPacketRecord] = {}
        self._mat_reag_study__audit: List[str] = []

    def upsert_study_packet_reag(self, rec_id: str, value: float, stage: str = "UPLOADED") -> MaterialsReportAggregatorStudyPacketRecord:
        """Create or update StudyPacket record with byte_size in report_aggregator."""
        mat_reag_study__rec = MaterialsReportAggregatorStudyPacketRecord(
            study_packet_id=rec_id,
            materials_reag_stage=stage,
            byte_size_reag=float(value),
        )
        self._mat_reag_study__registry[rec_id] = mat_reag_study__rec
        self._mat_reag_study__audit.append(f"MAT:reag:StudyPacket:{rec_id}={value:.2f}")
        return mat_reag_study__rec

    def smooth_study_packet_series(self, mat_reag_study__series: List[float], alpha: float = 0.5) -> Dict[str, Any]:
        """Apply exponential smoothing over StudyPacket byte_size time series."""
        if not mat_reag_study__series:
            return {"entity": "StudyPacket", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        mat_reag_study__ema = mat_reag_study__series[0] * self.MAT_STUDY_PACKET_FACTOR
        mat_reag_study__prev = mat_reag_study__ema
        for mat_reag_study__pt in mat_reag_study__series[1:]:
            mat_reag_study__prev = mat_reag_study__ema
            mat_reag_study__adj = (mat_reag_study__pt * self.MAT_STUDY_PACKET_FACTOR) + 2.6
            mat_reag_study__ema = (alpha * mat_reag_study__adj) + ((1.0 - alpha) * mat_reag_study__ema)
        return {
            "entity": "StudyPacket",
            "metric": "byte_size",
            "ema": round(mat_reag_study__ema, 4),
            "slope": round(mat_reag_study__ema - mat_reag_study__prev, 4),
        }

    def filter_study_packet_above_reag(self, min_byte_size: float = 1.0) -> List[MaterialsReportAggregatorStudyPacketRecord]:
        """Return StudyPacket records in report_aggregator where byte_size_reag >= threshold."""
        return [r for r in self._mat_reag_study__registry.values() if r.byte_size_reag >= min_byte_size]

    def export_study_packet_snapshot_reag(self) -> str:
        """Serialize StudyPacket report_aggregator registry state as JSON snapshot."""
        mat_reag_study__rows = [
            {
                "id": r.study_packet_id,
                "stage": r.materials_reag_stage,
                "byte_size": r.byte_size_reag,
                "score": r.compute_study_packet_score_reag(),
            }
            for r in self._mat_reag_study__registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "report_aggregator", "entity": "StudyPacket", "rows": mat_reag_study__rows}, indent=2)

@dataclass
class MaterialsReportAggregatorAssetChecksumRecord:
    """Analytical Report Aggregator record for AssetChecksum in Materials (MAT)."""
    asset_checksum_id: str
    materials_reag_stage: str = "INDEXED"
    checksum_ops_reag: float = 13.9
    mat_reag_asset__tags: List[str] = field(default_factory=lambda: ["MAT", "reag", "asset_checksum"])
    mat_reag_asset__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_asset_checksum_score_reag(self, weight: float = 1.37) -> float:
        """Evaluate reag weighted checksum_ops score for AssetChecksum."""
        mat_reag_asset__raw = (self.checksum_ops_reag * weight) + 1.9
        mat_reag_asset__clamped = max(12.0, min(54.0, mat_reag_asset__raw))
        return round(mat_reag_asset__clamped, 4)

    def validate_asset_checksum_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify AssetChecksum report_aggregator invariants and checksum_ops bounds [12.0, 54.0]."""
        mat_reag_asset__issues: List[str] = []
        if not self.asset_checksum_id:
            mat_reag_asset__issues.append("MAT-reag-02: missing asset_checksum_id")
        if self.checksum_ops_reag < 12.0 or self.checksum_ops_reag > 54.0:
            mat_reag_asset__issues.append(f"MAT-reag-02: checksum_ops={self.checksum_ops_reag} outside [12.0, 54.0]")
        if self.materials_reag_stage not in MAT_REPORT_AGGREGATOR_STATES:
            mat_reag_asset__issues.append(f"MAT-reag-02: invalid stage {self.materials_reag_stage}")
        return len(mat_reag_asset__issues) == 0, mat_reag_asset__issues


class MaterialsReportAggregatorAssetChecksumProcessor:
    """Analytical Report Aggregator processor for AssetChecksum within Materials (MAT)."""

    MAT_ASSET_CHECKSUM_LIMIT = 54
    MAT_ASSET_CHECKSUM_FACTOR = 1.37

    def __init__(self):
        self._mat_reag_asset__registry: Dict[str, MaterialsReportAggregatorAssetChecksumRecord] = {}
        self._mat_reag_asset__audit: List[str] = []

    def upsert_asset_checksum_reag(self, rec_id: str, value: float, stage: str = "INDEXED") -> MaterialsReportAggregatorAssetChecksumRecord:
        """Create or update AssetChecksum record with checksum_ops in report_aggregator."""
        mat_reag_asset__rec = MaterialsReportAggregatorAssetChecksumRecord(
            asset_checksum_id=rec_id,
            materials_reag_stage=stage,
            checksum_ops_reag=float(value),
        )
        self._mat_reag_asset__registry[rec_id] = mat_reag_asset__rec
        self._mat_reag_asset__audit.append(f"MAT:reag:AssetChecksum:{rec_id}={value:.2f}")
        return mat_reag_asset__rec

    def quantiles_asset_checksum_band(self, mat_reag_asset__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for AssetChecksum checksum_ops."""
        if not mat_reag_asset__values:
            return {"entity": "AssetChecksum", "mode": "quantile_reag", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        mat_reag_asset__sorted = sorted(round(v * self.MAT_ASSET_CHECKSUM_FACTOR + 1.9, 4) for v in mat_reag_asset__values)
        mat_reag_asset__k = len(mat_reag_asset__sorted) - 1
        mat_reag_asset__p25 = mat_reag_asset__sorted[int(0.25 * mat_reag_asset__k)]
        mat_reag_asset__p50 = mat_reag_asset__sorted[int(0.50 * mat_reag_asset__k)]
        mat_reag_asset__p90 = mat_reag_asset__sorted[int(0.90 * mat_reag_asset__k)]
        return {
            "entity": "AssetChecksum",
            "metric": "checksum_ops",
            "p25": mat_reag_asset__p25,
            "p50": mat_reag_asset__p50,
            "p90": mat_reag_asset__p90,
        }

    def filter_asset_checksum_above_reag(self, min_checksum_ops: float = 15.5) -> List[MaterialsReportAggregatorAssetChecksumRecord]:
        """Return AssetChecksum records in report_aggregator where checksum_ops_reag >= threshold."""
        return [r for r in self._mat_reag_asset__registry.values() if r.checksum_ops_reag >= min_checksum_ops]

    def export_asset_checksum_snapshot_reag(self) -> str:
        """Serialize AssetChecksum report_aggregator registry state as JSON snapshot."""
        mat_reag_asset__rows = [
            {
                "id": r.asset_checksum_id,
                "stage": r.materials_reag_stage,
                "checksum_ops": r.checksum_ops_reag,
                "score": r.compute_asset_checksum_score_reag(),
            }
            for r in self._mat_reag_asset__registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "report_aggregator", "entity": "AssetChecksum", "rows": mat_reag_asset__rows}, indent=2)

@dataclass
class MaterialsReportAggregatorSnippetBundleRecord:
    """Analytical Report Aggregator record for SnippetBundle in Materials (MAT)."""
    snippet_bundle_id: str
    materials_reag_stage: str = "SHARED"
    download_rate_reag: float = 24.2
    mat_reag_snippe_tags: List[str] = field(default_factory=lambda: ["MAT", "reag", "snippet_bundle"])
    mat_reag_snippe_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_snippet_bundle_score_reag(self, weight: float = 1.54) -> float:
        """Evaluate reag weighted download_rate score for SnippetBundle."""
        mat_reag_snippe_raw = (self.download_rate_reag * weight) + 1.2
        mat_reag_snippe_clamped = max(23.0, min(83.0, mat_reag_snippe_raw))
        return round(mat_reag_snippe_clamped, 4)

    def validate_snippet_bundle_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify SnippetBundle report_aggregator invariants and download_rate bounds [23.0, 83.0]."""
        mat_reag_snippe_issues: List[str] = []
        if not self.snippet_bundle_id:
            mat_reag_snippe_issues.append("MAT-reag-03: missing snippet_bundle_id")
        if self.download_rate_reag < 23.0 or self.download_rate_reag > 83.0:
            mat_reag_snippe_issues.append(f"MAT-reag-03: download_rate={self.download_rate_reag} outside [23.0, 83.0]")
        if self.materials_reag_stage not in MAT_REPORT_AGGREGATOR_STATES:
            mat_reag_snippe_issues.append(f"MAT-reag-03: invalid stage {self.materials_reag_stage}")
        return len(mat_reag_snippe_issues) == 0, mat_reag_snippe_issues


class MaterialsReportAggregatorSnippetBundleProcessor:
    """Analytical Report Aggregator processor for SnippetBundle within Materials (MAT)."""

    MAT_SNIPPET_BUNDLE_LIMIT = 83
    MAT_SNIPPET_BUNDLE_FACTOR = 1.54

    def __init__(self):
        self._mat_reag_snippe_registry: Dict[str, MaterialsReportAggregatorSnippetBundleRecord] = {}
        self._mat_reag_snippe_audit: List[str] = []

    def upsert_snippet_bundle_reag(self, rec_id: str, value: float, stage: str = "SHARED") -> MaterialsReportAggregatorSnippetBundleRecord:
        """Create or update SnippetBundle record with download_rate in report_aggregator."""
        mat_reag_snippe_rec = MaterialsReportAggregatorSnippetBundleRecord(
            snippet_bundle_id=rec_id,
            materials_reag_stage=stage,
            download_rate_reag=float(value),
        )
        self._mat_reag_snippe_registry[rec_id] = mat_reag_snippe_rec
        self._mat_reag_snippe_audit.append(f"MAT:reag:SnippetBundle:{rec_id}={value:.2f}")
        return mat_reag_snippe_rec

    def audit_snippet_bundle_drift(self, mat_reag_snippe_obs: List[float]) -> Dict[str, Any]:
        """Evaluate SnippetBundle threshold drift and integrity digest."""
        mat_reag_snippe_breaches = [x for x in mat_reag_snippe_obs if x < 23.0 or x > 83.0]
        mat_reag_snippe_digest_src = f"MAT:reag:SnippetBundle:{len(mat_reag_snippe_obs)}:{len(mat_reag_snippe_breaches)}"
        mat_reag_snippe_digest = hashlib.sha256(mat_reag_snippe_digest_src.encode("utf-8")).hexdigest()[:16]
        mat_reag_snippe_ratio = round(len(mat_reag_snippe_breaches) / float(len(mat_reag_snippe_obs)), 4) if mat_reag_snippe_obs else 0.0
        return {
            "entity": "SnippetBundle",
            "total": len(mat_reag_snippe_obs),
            "breaches": len(mat_reag_snippe_breaches),
            "breach_ratio": mat_reag_snippe_ratio,
            "digest": mat_reag_snippe_digest,
        }

    def filter_snippet_bundle_above_reag(self, min_download_rate: float = 30.0) -> List[MaterialsReportAggregatorSnippetBundleRecord]:
        """Return SnippetBundle records in report_aggregator where download_rate_reag >= threshold."""
        return [r for r in self._mat_reag_snippe_registry.values() if r.download_rate_reag >= min_download_rate]

    def export_snippet_bundle_snapshot_reag(self) -> str:
        """Serialize SnippetBundle report_aggregator registry state as JSON snapshot."""
        mat_reag_snippe_rows = [
            {
                "id": r.snippet_bundle_id,
                "stage": r.materials_reag_stage,
                "download_rate": r.download_rate_reag,
                "score": r.compute_snippet_bundle_score_reag(),
            }
            for r in self._mat_reag_snippe_registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "report_aggregator", "entity": "SnippetBundle", "rows": mat_reag_snippe_rows}, indent=2)

@dataclass
class MaterialsReportAggregatorSlideDeckRecord:
    """Analytical Report Aggregator record for SlideDeck in Materials (MAT)."""
    slide_deck_id: str
    materials_reag_stage: str = "DEPRECATED"
    version_num_reag: float = 9.5
    mat_reag_slide__tags: List[str] = field(default_factory=lambda: ["MAT", "reag", "slide_deck"])
    mat_reag_slide__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_slide_deck_score_reag(self, weight: float = 1.71) -> float:
        """Evaluate reag weighted version_num score for SlideDeck."""
        mat_reag_slide__raw = (self.version_num_reag * weight) + 0.5
        mat_reag_slide__clamped = max(9.0, min(112.0, mat_reag_slide__raw))
        return round(mat_reag_slide__clamped, 4)

    def validate_slide_deck_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify SlideDeck report_aggregator invariants and version_num bounds [9.0, 112.0]."""
        mat_reag_slide__issues: List[str] = []
        if not self.slide_deck_id:
            mat_reag_slide__issues.append("MAT-reag-04: missing slide_deck_id")
        if self.version_num_reag < 9.0 or self.version_num_reag > 112.0:
            mat_reag_slide__issues.append(f"MAT-reag-04: version_num={self.version_num_reag} outside [9.0, 112.0]")
        if self.materials_reag_stage not in MAT_REPORT_AGGREGATOR_STATES:
            mat_reag_slide__issues.append(f"MAT-reag-04: invalid stage {self.materials_reag_stage}")
        return len(mat_reag_slide__issues) == 0, mat_reag_slide__issues


class MaterialsReportAggregatorSlideDeckProcessor:
    """Analytical Report Aggregator processor for SlideDeck within Materials (MAT)."""

    MAT_SLIDE_DECK_LIMIT = 112
    MAT_SLIDE_DECK_FACTOR = 1.71

    def __init__(self):
        self._mat_reag_slide__registry: Dict[str, MaterialsReportAggregatorSlideDeckRecord] = {}
        self._mat_reag_slide__audit: List[str] = []

    def upsert_slide_deck_reag(self, rec_id: str, value: float, stage: str = "DEPRECATED") -> MaterialsReportAggregatorSlideDeckRecord:
        """Create or update SlideDeck record with version_num in report_aggregator."""
        mat_reag_slide__rec = MaterialsReportAggregatorSlideDeckRecord(
            slide_deck_id=rec_id,
            materials_reag_stage=stage,
            version_num_reag=float(value),
        )
        self._mat_reag_slide__registry[rec_id] = mat_reag_slide__rec
        self._mat_reag_slide__audit.append(f"MAT:reag:SlideDeck:{rec_id}={value:.2f}")
        return mat_reag_slide__rec

    def entropy_slide_deck_buckets(self, mat_reag_slide__points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for SlideDeck."""
        if not mat_reag_slide__points:
            return {"entity": "SlideDeck", "mode": "entropy_reag", "entropy": 0.0, "bins": bins}
        mat_reag_slide__lo, mat_reag_slide__hi = min(mat_reag_slide__points), max(mat_reag_slide__points)
        mat_reag_slide__span = (mat_reag_slide__hi - mat_reag_slide__lo) or 1.0
        mat_reag_slide__hist = [0] * bins
        for mat_reag_slide__p in mat_reag_slide__points:
            mat_reag_slide__bi = min(bins - 1, int(((mat_reag_slide__p - mat_reag_slide__lo) / mat_reag_slide__span) * bins))
            mat_reag_slide__hist[mat_reag_slide__bi] += 1
        mat_reag_slide__tot = float(len(mat_reag_slide__points))
        mat_reag_slide__ent = -sum((c / mat_reag_slide__tot) * math.log2(c / mat_reag_slide__tot) for c in mat_reag_slide__hist if c > 0)
        return {
            "entity": "SlideDeck",
            "bins": mat_reag_slide__hist,
            "entropy": round(mat_reag_slide__ent, 4),
        }

    def filter_slide_deck_above_reag(self, min_version_num: float = 19.5) -> List[MaterialsReportAggregatorSlideDeckRecord]:
        """Return SlideDeck records in report_aggregator where version_num_reag >= threshold."""
        return [r for r in self._mat_reag_slide__registry.values() if r.version_num_reag >= min_version_num]

    def export_slide_deck_snapshot_reag(self) -> str:
        """Serialize SlideDeck report_aggregator registry state as JSON snapshot."""
        mat_reag_slide__rows = [
            {
                "id": r.slide_deck_id,
                "stage": r.materials_reag_stage,
                "version_num": r.version_num_reag,
                "score": r.compute_slide_deck_score_reag(),
            }
            for r in self._mat_reag_slide__registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "report_aggregator", "entity": "SlideDeck", "rows": mat_reag_slide__rows}, indent=2)

@dataclass
class MaterialsReportAggregatorDownloadQuotaRecord:
    """Analytical Report Aggregator record for DownloadQuota in Materials (MAT)."""
    download_quota_id: str
    materials_reag_stage: str = "UPLOADED"
    byte_size_reag: float = 24.5
    mat_reag_downlo_tags: List[str] = field(default_factory=lambda: ["MAT", "reag", "download_quota"])
    mat_reag_downlo_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_download_quota_score_reag(self, weight: float = 1.03) -> float:
        """Evaluate reag weighted byte_size score for DownloadQuota."""
        mat_reag_downlo_raw = (self.byte_size_reag * weight) + 4.5
        mat_reag_downlo_clamped = max(20.0, min(141.0, mat_reag_downlo_raw))
        return round(mat_reag_downlo_clamped, 4)

    def validate_download_quota_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify DownloadQuota report_aggregator invariants and byte_size bounds [20.0, 141.0]."""
        mat_reag_downlo_issues: List[str] = []
        if not self.download_quota_id:
            mat_reag_downlo_issues.append("MAT-reag-05: missing download_quota_id")
        if self.byte_size_reag < 20.0 or self.byte_size_reag > 141.0:
            mat_reag_downlo_issues.append(f"MAT-reag-05: byte_size={self.byte_size_reag} outside [20.0, 141.0]")
        if self.materials_reag_stage not in MAT_REPORT_AGGREGATOR_STATES:
            mat_reag_downlo_issues.append(f"MAT-reag-05: invalid stage {self.materials_reag_stage}")
        return len(mat_reag_downlo_issues) == 0, mat_reag_downlo_issues


class MaterialsReportAggregatorDownloadQuotaProcessor:
    """Analytical Report Aggregator processor for DownloadQuota within Materials (MAT)."""

    MAT_DOWNLOAD_QUOTA_LIMIT = 141
    MAT_DOWNLOAD_QUOTA_FACTOR = 1.03

    def __init__(self):
        self._mat_reag_downlo_registry: Dict[str, MaterialsReportAggregatorDownloadQuotaRecord] = {}
        self._mat_reag_downlo_audit: List[str] = []

    def upsert_download_quota_reag(self, rec_id: str, value: float, stage: str = "UPLOADED") -> MaterialsReportAggregatorDownloadQuotaRecord:
        """Create or update DownloadQuota record with byte_size in report_aggregator."""
        mat_reag_downlo_rec = MaterialsReportAggregatorDownloadQuotaRecord(
            download_quota_id=rec_id,
            materials_reag_stage=stage,
            byte_size_reag=float(value),
        )
        self._mat_reag_downlo_registry[rec_id] = mat_reag_downlo_rec
        self._mat_reag_downlo_audit.append(f"MAT:reag:DownloadQuota:{rec_id}={value:.2f}")
        return mat_reag_downlo_rec

    def evaluate_download_quota_cohort(self, mat_reag_downlo_samples: List[float]) -> Dict[str, Any]:
        """Compute DownloadQuota cohort dispersion and z-score outlier count."""
        if not mat_reag_downlo_samples:
            return {"entity": "DownloadQuota", "mode": "zscore_reag", "count": 0, "mean": 0.0, "outliers": 0}
        mat_reag_downlo_scaled = [round((v * self.MAT_DOWNLOAD_QUOTA_FACTOR) + 4.5, 4) for v in mat_reag_downlo_samples]
        mat_reag_downlo_n = len(mat_reag_downlo_scaled)
        mat_reag_downlo_mean = sum(mat_reag_downlo_scaled) / float(mat_reag_downlo_n)
        mat_reag_downlo_var = sum((x - mat_reag_downlo_mean) ** 2 for x in mat_reag_downlo_scaled) / float(mat_reag_downlo_n)
        mat_reag_downlo_std = math.sqrt(mat_reag_downlo_var) or 1e-6
        mat_reag_downlo_outliers = sum(1 for x in mat_reag_downlo_scaled if abs(x - mat_reag_downlo_mean) > 2.0 * mat_reag_downlo_std)
        return {
            "entity": "DownloadQuota",
            "metric": "byte_size",
            "count": mat_reag_downlo_n,
            "mean": round(mat_reag_downlo_mean, 4),
            "std_dev": round(mat_reag_downlo_std, 4),
            "outliers": mat_reag_downlo_outliers,
        }

    def filter_download_quota_above_reag(self, min_byte_size: float = 34.0) -> List[MaterialsReportAggregatorDownloadQuotaRecord]:
        """Return DownloadQuota records in report_aggregator where byte_size_reag >= threshold."""
        return [r for r in self._mat_reag_downlo_registry.values() if r.byte_size_reag >= min_byte_size]

    def export_download_quota_snapshot_reag(self) -> str:
        """Serialize DownloadQuota report_aggregator registry state as JSON snapshot."""
        mat_reag_downlo_rows = [
            {
                "id": r.download_quota_id,
                "stage": r.materials_reag_stage,
                "byte_size": r.byte_size_reag,
                "score": r.compute_download_quota_score_reag(),
            }
            for r in self._mat_reag_downlo_registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "report_aggregator", "entity": "DownloadQuota", "rows": mat_reag_downlo_rows}, indent=2)

@dataclass
class MaterialsReportAggregatorVersionTagRecord:
    """Analytical Report Aggregator record for VersionTag in Materials (MAT)."""
    version_tag_id: str
    materials_reag_stage: str = "INDEXED"
    checksum_ops_reag: float = 9.8
    mat_reag_versio_tags: List[str] = field(default_factory=lambda: ["MAT", "reag", "version_tag"])
    mat_reag_versio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_version_tag_score_reag(self, weight: float = 1.2) -> float:
        """Evaluate reag weighted checksum_ops score for VersionTag."""
        mat_reag_versio_raw = (self.checksum_ops_reag * weight) + 3.8
        mat_reag_versio_clamped = max(6.0, min(170.0, mat_reag_versio_raw))
        return round(mat_reag_versio_clamped, 4)

    def validate_version_tag_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify VersionTag report_aggregator invariants and checksum_ops bounds [6.0, 170.0]."""
        mat_reag_versio_issues: List[str] = []
        if not self.version_tag_id:
            mat_reag_versio_issues.append("MAT-reag-06: missing version_tag_id")
        if self.checksum_ops_reag < 6.0 or self.checksum_ops_reag > 170.0:
            mat_reag_versio_issues.append(f"MAT-reag-06: checksum_ops={self.checksum_ops_reag} outside [6.0, 170.0]")
        if self.materials_reag_stage not in MAT_REPORT_AGGREGATOR_STATES:
            mat_reag_versio_issues.append(f"MAT-reag-06: invalid stage {self.materials_reag_stage}")
        return len(mat_reag_versio_issues) == 0, mat_reag_versio_issues


class MaterialsReportAggregatorVersionTagProcessor:
    """Analytical Report Aggregator processor for VersionTag within Materials (MAT)."""

    MAT_VERSION_TAG_LIMIT = 170
    MAT_VERSION_TAG_FACTOR = 1.2

    def __init__(self):
        self._mat_reag_versio_registry: Dict[str, MaterialsReportAggregatorVersionTagRecord] = {}
        self._mat_reag_versio_audit: List[str] = []

    def upsert_version_tag_reag(self, rec_id: str, value: float, stage: str = "INDEXED") -> MaterialsReportAggregatorVersionTagRecord:
        """Create or update VersionTag record with checksum_ops in report_aggregator."""
        mat_reag_versio_rec = MaterialsReportAggregatorVersionTagRecord(
            version_tag_id=rec_id,
            materials_reag_stage=stage,
            checksum_ops_reag=float(value),
        )
        self._mat_reag_versio_registry[rec_id] = mat_reag_versio_rec
        self._mat_reag_versio_audit.append(f"MAT:reag:VersionTag:{rec_id}={value:.2f}")
        return mat_reag_versio_rec

    def smooth_version_tag_series(self, mat_reag_versio_series: List[float], alpha: float = 0.55) -> Dict[str, Any]:
        """Apply exponential smoothing over VersionTag checksum_ops time series."""
        if not mat_reag_versio_series:
            return {"entity": "VersionTag", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        mat_reag_versio_ema = mat_reag_versio_series[0] * self.MAT_VERSION_TAG_FACTOR
        mat_reag_versio_prev = mat_reag_versio_ema
        for mat_reag_versio_pt in mat_reag_versio_series[1:]:
            mat_reag_versio_prev = mat_reag_versio_ema
            mat_reag_versio_adj = (mat_reag_versio_pt * self.MAT_VERSION_TAG_FACTOR) + 3.8
            mat_reag_versio_ema = (alpha * mat_reag_versio_adj) + ((1.0 - alpha) * mat_reag_versio_ema)
        return {
            "entity": "VersionTag",
            "metric": "checksum_ops",
            "ema": round(mat_reag_versio_ema, 4),
            "slope": round(mat_reag_versio_ema - mat_reag_versio_prev, 4),
        }

    def filter_version_tag_above_reag(self, min_checksum_ops: float = 23.5) -> List[MaterialsReportAggregatorVersionTagRecord]:
        """Return VersionTag records in report_aggregator where checksum_ops_reag >= threshold."""
        return [r for r in self._mat_reag_versio_registry.values() if r.checksum_ops_reag >= min_checksum_ops]

    def export_version_tag_snapshot_reag(self) -> str:
        """Serialize VersionTag report_aggregator registry state as JSON snapshot."""
        mat_reag_versio_rows = [
            {
                "id": r.version_tag_id,
                "stage": r.materials_reag_stage,
                "checksum_ops": r.checksum_ops_reag,
                "score": r.compute_version_tag_score_reag(),
            }
            for r in self._mat_reag_versio_registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "report_aggregator", "entity": "VersionTag", "rows": mat_reag_versio_rows}, indent=2)
