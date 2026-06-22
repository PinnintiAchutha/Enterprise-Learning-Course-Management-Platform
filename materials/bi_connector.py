"""Enterprise LMS Materials: Business Intelligence Data Connector.

Domain Code: MAT | Module: materials.bi_connector
Implements flat warehouse projection, incremental watermarks, and cube feeds for StudyPacket, AssetChecksum, and SnippetBundle.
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

MAT_BI_CONNECTOR_VERSION = "2.6.9"
MAT_BI_CONNECTOR_SEED = 359
MAT_BI_CONNECTOR_STATES = ('UPLOADED', 'INDEXED', 'SHARED', 'DEPRECATED')
MAT_BI_CONNECTOR_METRICS = ('byte_size', 'checksum_ops', 'download_rate', 'version_num')


@dataclass
class MaterialsBiConnectorDescriptor:
    """Typed descriptor for Materials StudyPacket (MAT)."""
    materials_uid: str = field(default_factory=lambda: f"MAT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "StudyPacket"
    lifecycle_state: str = "UPLOADED"
    byte_size: float = 0.34
    checksum_ops: float = 2.45
    download_rate: float = 99.0
    version_num: float = 0.7
    labels: List[str] = field(default_factory=lambda: ["materials", "mat", "bi_connector"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_mat(self) -> str:
        """Generate deterministic SHA-256 signature for StudyPacket."""
        raw_str = f"{self.materials_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.byte_size:.4f}|mat_bi_connector_359"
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

class MaterialsBiConnectorService:
    """Specialized Business Intelligence Data Connector controller for Materials (MAT)."""

    def __init__(self, capacity: int = 459):
        self.capacity = capacity
        self._materials_bi_connector_items: Dict[str, MaterialsBiConnectorDescriptor] = {}
        self._materials_bi_connector_events: List[str] = []

    def register_study_packet_mat(self, item: MaterialsBiConnectorDescriptor) -> MaterialsBiConnectorDescriptor:
        """Register StudyPacket descriptor inside Materials bi_connector."""
        uid = item.materials_uid
        self._materials_bi_connector_items[uid] = item
        self._materials_bi_connector_events.append(f"MAT:BI_CONNECTOR:REG:{uid}")
        return item

    def summarize_asset_checksum_mat(self) -> Dict[str, Any]:
        """Summarize byte_size and checksum_ops across registered AssetChecksum records."""
        items = list(self._materials_bi_connector_items.values())
        if not items:
            return {"domain": "materials", "archetype": "bi_connector", "count": 0, "byte_size_avg": 0.0}
        avg_m0 = sum(getattr(it, "byte_size", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "checksum_ops", 0.0) for it in items) / len(items)
        return {
            "domain": "materials",
            "archetype": "bi_connector",
            "count": len(items),
            "byte_size_avg": round(avg_m0, 4),
            "checksum_ops_avg": round(avg_m1, 4),
        }

@dataclass
class MaterialsBiConnectorStudyPacketRecord:
    """Business Intelligence Data Connector record for StudyPacket in Materials (MAT)."""
    study_packet_id: str
    materials_bico_stage: str = "UPLOADED"
    byte_size_bico: float = 14.3
    mat_bico_study__tags: List[str] = field(default_factory=lambda: ["MAT", "bico", "study_packet"])
    mat_bico_study__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_study_packet_score_bico(self, weight: float = 1.19) -> float:
        """Evaluate bico weighted byte_size score for StudyPacket."""
        mat_bico_study__raw = (self.byte_size_bico * weight) + 4.3
        mat_bico_study__clamped = max(10.0, min(109.0, mat_bico_study__raw))
        return round(mat_bico_study__clamped, 4)

    def validate_study_packet_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify StudyPacket bi_connector invariants and byte_size bounds [10.0, 109.0]."""
        mat_bico_study__issues: List[str] = []
        if not self.study_packet_id:
            mat_bico_study__issues.append("MAT-bico-01: missing study_packet_id")
        if self.byte_size_bico < 10.0 or self.byte_size_bico > 109.0:
            mat_bico_study__issues.append(f"MAT-bico-01: byte_size={self.byte_size_bico} outside [10.0, 109.0]")
        if self.materials_bico_stage not in MAT_BI_CONNECTOR_STATES:
            mat_bico_study__issues.append(f"MAT-bico-01: invalid stage {self.materials_bico_stage}")
        return len(mat_bico_study__issues) == 0, mat_bico_study__issues


class MaterialsBiConnectorStudyPacketProcessor:
    """Business Intelligence Data Connector processor for StudyPacket within Materials (MAT)."""

    MAT_STUDY_PACKET_LIMIT = 109
    MAT_STUDY_PACKET_FACTOR = 1.19

    def __init__(self):
        self._mat_bico_study__registry: Dict[str, MaterialsBiConnectorStudyPacketRecord] = {}
        self._mat_bico_study__audit: List[str] = []

    def upsert_study_packet_bico(self, rec_id: str, value: float, stage: str = "UPLOADED") -> MaterialsBiConnectorStudyPacketRecord:
        """Create or update StudyPacket record with byte_size in bi_connector."""
        mat_bico_study__rec = MaterialsBiConnectorStudyPacketRecord(
            study_packet_id=rec_id,
            materials_bico_stage=stage,
            byte_size_bico=float(value),
        )
        self._mat_bico_study__registry[rec_id] = mat_bico_study__rec
        self._mat_bico_study__audit.append(f"MAT:bico:StudyPacket:{rec_id}={value:.2f}")
        return mat_bico_study__rec

    def audit_study_packet_drift(self, mat_bico_study__obs: List[float]) -> Dict[str, Any]:
        """Evaluate StudyPacket threshold drift and integrity digest."""
        mat_bico_study__breaches = [x for x in mat_bico_study__obs if x < 10.0 or x > 109.0]
        mat_bico_study__digest_src = f"MAT:bico:StudyPacket:{len(mat_bico_study__obs)}:{len(mat_bico_study__breaches)}"
        mat_bico_study__digest = hashlib.sha256(mat_bico_study__digest_src.encode("utf-8")).hexdigest()[:16]
        mat_bico_study__ratio = round(len(mat_bico_study__breaches) / float(len(mat_bico_study__obs)), 4) if mat_bico_study__obs else 0.0
        return {
            "entity": "StudyPacket",
            "total": len(mat_bico_study__obs),
            "breaches": len(mat_bico_study__breaches),
            "breach_ratio": mat_bico_study__ratio,
            "digest": mat_bico_study__digest,
        }

    def filter_study_packet_above_bico(self, min_byte_size: float = 10.0) -> List[MaterialsBiConnectorStudyPacketRecord]:
        """Return StudyPacket records in bi_connector where byte_size_bico >= threshold."""
        return [r for r in self._mat_bico_study__registry.values() if r.byte_size_bico >= min_byte_size]

    def export_study_packet_snapshot_bico(self) -> str:
        """Serialize StudyPacket bi_connector registry state as JSON snapshot."""
        mat_bico_study__rows = [
            {
                "id": r.study_packet_id,
                "stage": r.materials_bico_stage,
                "byte_size": r.byte_size_bico,
                "score": r.compute_study_packet_score_bico(),
            }
            for r in self._mat_bico_study__registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "bi_connector", "entity": "StudyPacket", "rows": mat_bico_study__rows}, indent=2)

@dataclass
class MaterialsBiConnectorAssetChecksumRecord:
    """Business Intelligence Data Connector record for AssetChecksum in Materials (MAT)."""
    asset_checksum_id: str
    materials_bico_stage: str = "INDEXED"
    checksum_ops_bico: float = 23.6
    mat_bico_asset__tags: List[str] = field(default_factory=lambda: ["MAT", "bico", "asset_checksum"])
    mat_bico_asset__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_asset_checksum_score_bico(self, weight: float = 1.36) -> float:
        """Evaluate bico weighted checksum_ops score for AssetChecksum."""
        mat_bico_asset__raw = (self.checksum_ops_bico * weight) + 2.6
        mat_bico_asset__clamped = max(21.0, min(138.0, mat_bico_asset__raw))
        return round(mat_bico_asset__clamped, 4)

    def validate_asset_checksum_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify AssetChecksum bi_connector invariants and checksum_ops bounds [21.0, 138.0]."""
        mat_bico_asset__issues: List[str] = []
        if not self.asset_checksum_id:
            mat_bico_asset__issues.append("MAT-bico-02: missing asset_checksum_id")
        if self.checksum_ops_bico < 21.0 or self.checksum_ops_bico > 138.0:
            mat_bico_asset__issues.append(f"MAT-bico-02: checksum_ops={self.checksum_ops_bico} outside [21.0, 138.0]")
        if self.materials_bico_stage not in MAT_BI_CONNECTOR_STATES:
            mat_bico_asset__issues.append(f"MAT-bico-02: invalid stage {self.materials_bico_stage}")
        return len(mat_bico_asset__issues) == 0, mat_bico_asset__issues


class MaterialsBiConnectorAssetChecksumProcessor:
    """Business Intelligence Data Connector processor for AssetChecksum within Materials (MAT)."""

    MAT_ASSET_CHECKSUM_LIMIT = 138
    MAT_ASSET_CHECKSUM_FACTOR = 1.36

    def __init__(self):
        self._mat_bico_asset__registry: Dict[str, MaterialsBiConnectorAssetChecksumRecord] = {}
        self._mat_bico_asset__audit: List[str] = []

    def upsert_asset_checksum_bico(self, rec_id: str, value: float, stage: str = "INDEXED") -> MaterialsBiConnectorAssetChecksumRecord:
        """Create or update AssetChecksum record with checksum_ops in bi_connector."""
        mat_bico_asset__rec = MaterialsBiConnectorAssetChecksumRecord(
            asset_checksum_id=rec_id,
            materials_bico_stage=stage,
            checksum_ops_bico=float(value),
        )
        self._mat_bico_asset__registry[rec_id] = mat_bico_asset__rec
        self._mat_bico_asset__audit.append(f"MAT:bico:AssetChecksum:{rec_id}={value:.2f}")
        return mat_bico_asset__rec

    def entropy_asset_checksum_buckets(self, mat_bico_asset__points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for AssetChecksum."""
        if not mat_bico_asset__points:
            return {"entity": "AssetChecksum", "mode": "entropy_bico", "entropy": 0.0, "bins": bins}
        mat_bico_asset__lo, mat_bico_asset__hi = min(mat_bico_asset__points), max(mat_bico_asset__points)
        mat_bico_asset__span = (mat_bico_asset__hi - mat_bico_asset__lo) or 1.0
        mat_bico_asset__hist = [0] * bins
        for mat_bico_asset__p in mat_bico_asset__points:
            mat_bico_asset__bi = min(bins - 1, int(((mat_bico_asset__p - mat_bico_asset__lo) / mat_bico_asset__span) * bins))
            mat_bico_asset__hist[mat_bico_asset__bi] += 1
        mat_bico_asset__tot = float(len(mat_bico_asset__points))
        mat_bico_asset__ent = -sum((c / mat_bico_asset__tot) * math.log2(c / mat_bico_asset__tot) for c in mat_bico_asset__hist if c > 0)
        return {
            "entity": "AssetChecksum",
            "bins": mat_bico_asset__hist,
            "entropy": round(mat_bico_asset__ent, 4),
        }

    def filter_asset_checksum_above_bico(self, min_checksum_ops: float = 24.5) -> List[MaterialsBiConnectorAssetChecksumRecord]:
        """Return AssetChecksum records in bi_connector where checksum_ops_bico >= threshold."""
        return [r for r in self._mat_bico_asset__registry.values() if r.checksum_ops_bico >= min_checksum_ops]

    def export_asset_checksum_snapshot_bico(self) -> str:
        """Serialize AssetChecksum bi_connector registry state as JSON snapshot."""
        mat_bico_asset__rows = [
            {
                "id": r.asset_checksum_id,
                "stage": r.materials_bico_stage,
                "checksum_ops": r.checksum_ops_bico,
                "score": r.compute_asset_checksum_score_bico(),
            }
            for r in self._mat_bico_asset__registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "bi_connector", "entity": "AssetChecksum", "rows": mat_bico_asset__rows}, indent=2)

@dataclass
class MaterialsBiConnectorSnippetBundleRecord:
    """Business Intelligence Data Connector record for SnippetBundle in Materials (MAT)."""
    snippet_bundle_id: str
    materials_bico_stage: str = "SHARED"
    download_rate_bico: float = 7.9
    mat_bico_snippe_tags: List[str] = field(default_factory=lambda: ["MAT", "bico", "snippet_bundle"])
    mat_bico_snippe_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_snippet_bundle_score_bico(self, weight: float = 1.53) -> float:
        """Evaluate bico weighted download_rate score for SnippetBundle."""
        mat_bico_snippe_raw = (self.download_rate_bico * weight) + 0.9
        mat_bico_snippe_clamped = max(7.0, min(167.0, mat_bico_snippe_raw))
        return round(mat_bico_snippe_clamped, 4)

    def validate_snippet_bundle_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify SnippetBundle bi_connector invariants and download_rate bounds [7.0, 167.0]."""
        mat_bico_snippe_issues: List[str] = []
        if not self.snippet_bundle_id:
            mat_bico_snippe_issues.append("MAT-bico-03: missing snippet_bundle_id")
        if self.download_rate_bico < 7.0 or self.download_rate_bico > 167.0:
            mat_bico_snippe_issues.append(f"MAT-bico-03: download_rate={self.download_rate_bico} outside [7.0, 167.0]")
        if self.materials_bico_stage not in MAT_BI_CONNECTOR_STATES:
            mat_bico_snippe_issues.append(f"MAT-bico-03: invalid stage {self.materials_bico_stage}")
        return len(mat_bico_snippe_issues) == 0, mat_bico_snippe_issues


class MaterialsBiConnectorSnippetBundleProcessor:
    """Business Intelligence Data Connector processor for SnippetBundle within Materials (MAT)."""

    MAT_SNIPPET_BUNDLE_LIMIT = 167
    MAT_SNIPPET_BUNDLE_FACTOR = 1.53

    def __init__(self):
        self._mat_bico_snippe_registry: Dict[str, MaterialsBiConnectorSnippetBundleRecord] = {}
        self._mat_bico_snippe_audit: List[str] = []

    def upsert_snippet_bundle_bico(self, rec_id: str, value: float, stage: str = "SHARED") -> MaterialsBiConnectorSnippetBundleRecord:
        """Create or update SnippetBundle record with download_rate in bi_connector."""
        mat_bico_snippe_rec = MaterialsBiConnectorSnippetBundleRecord(
            snippet_bundle_id=rec_id,
            materials_bico_stage=stage,
            download_rate_bico=float(value),
        )
        self._mat_bico_snippe_registry[rec_id] = mat_bico_snippe_rec
        self._mat_bico_snippe_audit.append(f"MAT:bico:SnippetBundle:{rec_id}={value:.2f}")
        return mat_bico_snippe_rec

    def evaluate_snippet_bundle_cohort(self, mat_bico_snippe_samples: List[float]) -> Dict[str, Any]:
        """Compute SnippetBundle cohort dispersion and z-score outlier count."""
        if not mat_bico_snippe_samples:
            return {"entity": "SnippetBundle", "mode": "zscore_bico", "count": 0, "mean": 0.0, "outliers": 0}
        mat_bico_snippe_scaled = [round((v * self.MAT_SNIPPET_BUNDLE_FACTOR) + 0.9, 4) for v in mat_bico_snippe_samples]
        mat_bico_snippe_n = len(mat_bico_snippe_scaled)
        mat_bico_snippe_mean = sum(mat_bico_snippe_scaled) / float(mat_bico_snippe_n)
        mat_bico_snippe_var = sum((x - mat_bico_snippe_mean) ** 2 for x in mat_bico_snippe_scaled) / float(mat_bico_snippe_n)
        mat_bico_snippe_std = math.sqrt(mat_bico_snippe_var) or 1e-6
        mat_bico_snippe_outliers = sum(1 for x in mat_bico_snippe_scaled if abs(x - mat_bico_snippe_mean) > 2.0 * mat_bico_snippe_std)
        return {
            "entity": "SnippetBundle",
            "metric": "download_rate",
            "count": mat_bico_snippe_n,
            "mean": round(mat_bico_snippe_mean, 4),
            "std_dev": round(mat_bico_snippe_std, 4),
            "outliers": mat_bico_snippe_outliers,
        }

    def filter_snippet_bundle_above_bico(self, min_download_rate: float = 14.0) -> List[MaterialsBiConnectorSnippetBundleRecord]:
        """Return SnippetBundle records in bi_connector where download_rate_bico >= threshold."""
        return [r for r in self._mat_bico_snippe_registry.values() if r.download_rate_bico >= min_download_rate]

    def export_snippet_bundle_snapshot_bico(self) -> str:
        """Serialize SnippetBundle bi_connector registry state as JSON snapshot."""
        mat_bico_snippe_rows = [
            {
                "id": r.snippet_bundle_id,
                "stage": r.materials_bico_stage,
                "download_rate": r.download_rate_bico,
                "score": r.compute_snippet_bundle_score_bico(),
            }
            for r in self._mat_bico_snippe_registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "bi_connector", "entity": "SnippetBundle", "rows": mat_bico_snippe_rows}, indent=2)

@dataclass
class MaterialsBiConnectorSlideDeckRecord:
    """Business Intelligence Data Connector record for SlideDeck in Materials (MAT)."""
    slide_deck_id: str
    materials_bico_stage: str = "DEPRECATED"
    version_num_bico: float = 21.9
    mat_bico_slide__tags: List[str] = field(default_factory=lambda: ["MAT", "bico", "slide_deck"])
    mat_bico_slide__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_slide_deck_score_bico(self, weight: float = 1.7) -> float:
        """Evaluate bico weighted version_num score for SlideDeck."""
        mat_bico_slide__raw = (self.version_num_bico * weight) + 3.9
        mat_bico_slide__clamped = max(18.0, min(196.0, mat_bico_slide__raw))
        return round(mat_bico_slide__clamped, 4)

    def validate_slide_deck_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify SlideDeck bi_connector invariants and version_num bounds [18.0, 196.0]."""
        mat_bico_slide__issues: List[str] = []
        if not self.slide_deck_id:
            mat_bico_slide__issues.append("MAT-bico-04: missing slide_deck_id")
        if self.version_num_bico < 18.0 or self.version_num_bico > 196.0:
            mat_bico_slide__issues.append(f"MAT-bico-04: version_num={self.version_num_bico} outside [18.0, 196.0]")
        if self.materials_bico_stage not in MAT_BI_CONNECTOR_STATES:
            mat_bico_slide__issues.append(f"MAT-bico-04: invalid stage {self.materials_bico_stage}")
        return len(mat_bico_slide__issues) == 0, mat_bico_slide__issues


class MaterialsBiConnectorSlideDeckProcessor:
    """Business Intelligence Data Connector processor for SlideDeck within Materials (MAT)."""

    MAT_SLIDE_DECK_LIMIT = 196
    MAT_SLIDE_DECK_FACTOR = 1.7

    def __init__(self):
        self._mat_bico_slide__registry: Dict[str, MaterialsBiConnectorSlideDeckRecord] = {}
        self._mat_bico_slide__audit: List[str] = []

    def upsert_slide_deck_bico(self, rec_id: str, value: float, stage: str = "DEPRECATED") -> MaterialsBiConnectorSlideDeckRecord:
        """Create or update SlideDeck record with version_num in bi_connector."""
        mat_bico_slide__rec = MaterialsBiConnectorSlideDeckRecord(
            slide_deck_id=rec_id,
            materials_bico_stage=stage,
            version_num_bico=float(value),
        )
        self._mat_bico_slide__registry[rec_id] = mat_bico_slide__rec
        self._mat_bico_slide__audit.append(f"MAT:bico:SlideDeck:{rec_id}={value:.2f}")
        return mat_bico_slide__rec

    def smooth_slide_deck_series(self, mat_bico_slide__series: List[float], alpha: float = 0.17) -> Dict[str, Any]:
        """Apply exponential smoothing over SlideDeck version_num time series."""
        if not mat_bico_slide__series:
            return {"entity": "SlideDeck", "mode": "ema_bico", "ema": 0.0, "slope": 0.0}
        mat_bico_slide__ema = mat_bico_slide__series[0] * self.MAT_SLIDE_DECK_FACTOR
        mat_bico_slide__prev = mat_bico_slide__ema
        for mat_bico_slide__pt in mat_bico_slide__series[1:]:
            mat_bico_slide__prev = mat_bico_slide__ema
            mat_bico_slide__adj = (mat_bico_slide__pt * self.MAT_SLIDE_DECK_FACTOR) + 3.9
            mat_bico_slide__ema = (alpha * mat_bico_slide__adj) + ((1.0 - alpha) * mat_bico_slide__ema)
        return {
            "entity": "SlideDeck",
            "metric": "version_num",
            "ema": round(mat_bico_slide__ema, 4),
            "slope": round(mat_bico_slide__ema - mat_bico_slide__prev, 4),
        }

    def filter_slide_deck_above_bico(self, min_version_num: float = 28.5) -> List[MaterialsBiConnectorSlideDeckRecord]:
        """Return SlideDeck records in bi_connector where version_num_bico >= threshold."""
        return [r for r in self._mat_bico_slide__registry.values() if r.version_num_bico >= min_version_num]

    def export_slide_deck_snapshot_bico(self) -> str:
        """Serialize SlideDeck bi_connector registry state as JSON snapshot."""
        mat_bico_slide__rows = [
            {
                "id": r.slide_deck_id,
                "stage": r.materials_bico_stage,
                "version_num": r.version_num_bico,
                "score": r.compute_slide_deck_score_bico(),
            }
            for r in self._mat_bico_slide__registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "bi_connector", "entity": "SlideDeck", "rows": mat_bico_slide__rows}, indent=2)

@dataclass
class MaterialsBiConnectorDownloadQuotaRecord:
    """Business Intelligence Data Connector record for DownloadQuota in Materials (MAT)."""
    download_quota_id: str
    materials_bico_stage: str = "UPLOADED"
    byte_size_bico: float = 6.2
    mat_bico_downlo_tags: List[str] = field(default_factory=lambda: ["MAT", "bico", "download_quota"])
    mat_bico_downlo_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_download_quota_score_bico(self, weight: float = 1.02) -> float:
        """Evaluate bico weighted byte_size score for DownloadQuota."""
        mat_bico_downlo_raw = (self.byte_size_bico * weight) + 2.2
        mat_bico_downlo_clamped = max(4.0, min(75.0, mat_bico_downlo_raw))
        return round(mat_bico_downlo_clamped, 4)

    def validate_download_quota_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify DownloadQuota bi_connector invariants and byte_size bounds [4.0, 75.0]."""
        mat_bico_downlo_issues: List[str] = []
        if not self.download_quota_id:
            mat_bico_downlo_issues.append("MAT-bico-05: missing download_quota_id")
        if self.byte_size_bico < 4.0 or self.byte_size_bico > 75.0:
            mat_bico_downlo_issues.append(f"MAT-bico-05: byte_size={self.byte_size_bico} outside [4.0, 75.0]")
        if self.materials_bico_stage not in MAT_BI_CONNECTOR_STATES:
            mat_bico_downlo_issues.append(f"MAT-bico-05: invalid stage {self.materials_bico_stage}")
        return len(mat_bico_downlo_issues) == 0, mat_bico_downlo_issues


class MaterialsBiConnectorDownloadQuotaProcessor:
    """Business Intelligence Data Connector processor for DownloadQuota within Materials (MAT)."""

    MAT_DOWNLOAD_QUOTA_LIMIT = 75
    MAT_DOWNLOAD_QUOTA_FACTOR = 1.02

    def __init__(self):
        self._mat_bico_downlo_registry: Dict[str, MaterialsBiConnectorDownloadQuotaRecord] = {}
        self._mat_bico_downlo_audit: List[str] = []

    def upsert_download_quota_bico(self, rec_id: str, value: float, stage: str = "UPLOADED") -> MaterialsBiConnectorDownloadQuotaRecord:
        """Create or update DownloadQuota record with byte_size in bi_connector."""
        mat_bico_downlo_rec = MaterialsBiConnectorDownloadQuotaRecord(
            download_quota_id=rec_id,
            materials_bico_stage=stage,
            byte_size_bico=float(value),
        )
        self._mat_bico_downlo_registry[rec_id] = mat_bico_downlo_rec
        self._mat_bico_downlo_audit.append(f"MAT:bico:DownloadQuota:{rec_id}={value:.2f}")
        return mat_bico_downlo_rec

    def quantiles_download_quota_band(self, mat_bico_downlo_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for DownloadQuota byte_size."""
        if not mat_bico_downlo_values:
            return {"entity": "DownloadQuota", "mode": "quantile_bico", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        mat_bico_downlo_sorted = sorted(round(v * self.MAT_DOWNLOAD_QUOTA_FACTOR + 2.2, 4) for v in mat_bico_downlo_values)
        mat_bico_downlo_k = len(mat_bico_downlo_sorted) - 1
        mat_bico_downlo_p25 = mat_bico_downlo_sorted[int(0.25 * mat_bico_downlo_k)]
        mat_bico_downlo_p50 = mat_bico_downlo_sorted[int(0.50 * mat_bico_downlo_k)]
        mat_bico_downlo_p90 = mat_bico_downlo_sorted[int(0.90 * mat_bico_downlo_k)]
        return {
            "entity": "DownloadQuota",
            "metric": "byte_size",
            "p25": mat_bico_downlo_p25,
            "p50": mat_bico_downlo_p50,
            "p90": mat_bico_downlo_p90,
        }

    def filter_download_quota_above_bico(self, min_byte_size: float = 18.0) -> List[MaterialsBiConnectorDownloadQuotaRecord]:
        """Return DownloadQuota records in bi_connector where byte_size_bico >= threshold."""
        return [r for r in self._mat_bico_downlo_registry.values() if r.byte_size_bico >= min_byte_size]

    def export_download_quota_snapshot_bico(self) -> str:
        """Serialize DownloadQuota bi_connector registry state as JSON snapshot."""
        mat_bico_downlo_rows = [
            {
                "id": r.download_quota_id,
                "stage": r.materials_bico_stage,
                "byte_size": r.byte_size_bico,
                "score": r.compute_download_quota_score_bico(),
            }
            for r in self._mat_bico_downlo_registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "bi_connector", "entity": "DownloadQuota", "rows": mat_bico_downlo_rows}, indent=2)

@dataclass
class MaterialsBiConnectorVersionTagRecord:
    """Business Intelligence Data Connector record for VersionTag in Materials (MAT)."""
    version_tag_id: str
    materials_bico_stage: str = "INDEXED"
    checksum_ops_bico: float = 15.5
    mat_bico_versio_tags: List[str] = field(default_factory=lambda: ["MAT", "bico", "version_tag"])
    mat_bico_versio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_version_tag_score_bico(self, weight: float = 1.19) -> float:
        """Evaluate bico weighted checksum_ops score for VersionTag."""
        mat_bico_versio_raw = (self.checksum_ops_bico * weight) + 0.5
        mat_bico_versio_clamped = max(15.0, min(104.0, mat_bico_versio_raw))
        return round(mat_bico_versio_clamped, 4)

    def validate_version_tag_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify VersionTag bi_connector invariants and checksum_ops bounds [15.0, 104.0]."""
        mat_bico_versio_issues: List[str] = []
        if not self.version_tag_id:
            mat_bico_versio_issues.append("MAT-bico-06: missing version_tag_id")
        if self.checksum_ops_bico < 15.0 or self.checksum_ops_bico > 104.0:
            mat_bico_versio_issues.append(f"MAT-bico-06: checksum_ops={self.checksum_ops_bico} outside [15.0, 104.0]")
        if self.materials_bico_stage not in MAT_BI_CONNECTOR_STATES:
            mat_bico_versio_issues.append(f"MAT-bico-06: invalid stage {self.materials_bico_stage}")
        return len(mat_bico_versio_issues) == 0, mat_bico_versio_issues


class MaterialsBiConnectorVersionTagProcessor:
    """Business Intelligence Data Connector processor for VersionTag within Materials (MAT)."""

    MAT_VERSION_TAG_LIMIT = 104
    MAT_VERSION_TAG_FACTOR = 1.19

    def __init__(self):
        self._mat_bico_versio_registry: Dict[str, MaterialsBiConnectorVersionTagRecord] = {}
        self._mat_bico_versio_audit: List[str] = []

    def upsert_version_tag_bico(self, rec_id: str, value: float, stage: str = "INDEXED") -> MaterialsBiConnectorVersionTagRecord:
        """Create or update VersionTag record with checksum_ops in bi_connector."""
        mat_bico_versio_rec = MaterialsBiConnectorVersionTagRecord(
            version_tag_id=rec_id,
            materials_bico_stage=stage,
            checksum_ops_bico=float(value),
        )
        self._mat_bico_versio_registry[rec_id] = mat_bico_versio_rec
        self._mat_bico_versio_audit.append(f"MAT:bico:VersionTag:{rec_id}={value:.2f}")
        return mat_bico_versio_rec

    def audit_version_tag_drift(self, mat_bico_versio_obs: List[float]) -> Dict[str, Any]:
        """Evaluate VersionTag threshold drift and integrity digest."""
        mat_bico_versio_breaches = [x for x in mat_bico_versio_obs if x < 15.0 or x > 104.0]
        mat_bico_versio_digest_src = f"MAT:bico:VersionTag:{len(mat_bico_versio_obs)}:{len(mat_bico_versio_breaches)}"
        mat_bico_versio_digest = hashlib.sha256(mat_bico_versio_digest_src.encode("utf-8")).hexdigest()[:16]
        mat_bico_versio_ratio = round(len(mat_bico_versio_breaches) / float(len(mat_bico_versio_obs)), 4) if mat_bico_versio_obs else 0.0
        return {
            "entity": "VersionTag",
            "total": len(mat_bico_versio_obs),
            "breaches": len(mat_bico_versio_breaches),
            "breach_ratio": mat_bico_versio_ratio,
            "digest": mat_bico_versio_digest,
        }

    def filter_version_tag_above_bico(self, min_checksum_ops: float = 32.5) -> List[MaterialsBiConnectorVersionTagRecord]:
        """Return VersionTag records in bi_connector where checksum_ops_bico >= threshold."""
        return [r for r in self._mat_bico_versio_registry.values() if r.checksum_ops_bico >= min_checksum_ops]

    def export_version_tag_snapshot_bico(self) -> str:
        """Serialize VersionTag bi_connector registry state as JSON snapshot."""
        mat_bico_versio_rows = [
            {
                "id": r.version_tag_id,
                "stage": r.materials_bico_stage,
                "checksum_ops": r.checksum_ops_bico,
                "score": r.compute_version_tag_score_bico(),
            }
            for r in self._mat_bico_versio_registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "bi_connector", "entity": "VersionTag", "rows": mat_bico_versio_rows}, indent=2)
