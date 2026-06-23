"""Enterprise LMS Materials: Alert & Notification Dispatcher.

Domain Code: MAT | Module: materials.notification_dispatcher
Implements channel routing, quiet-hour deferral, and digest batching for StudyPacket, AssetChecksum, and SnippetBundle.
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

MAT_NOTIFICATION_DISPATCHER_VERSION = "2.6.2"
MAT_NOTIFICATION_DISPATCHER_SEED = 352
MAT_NOTIFICATION_DISPATCHER_STATES = ('UPLOADED', 'INDEXED', 'SHARED', 'DEPRECATED')
MAT_NOTIFICATION_DISPATCHER_METRICS = ('byte_size', 'checksum_ops', 'download_rate', 'version_num')


@dataclass
class MaterialsNotificationDispatcherDescriptor:
    """Typed descriptor for Materials StudyPacket (MAT)."""
    materials_uid: str = field(default_factory=lambda: f"MAT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "StudyPacket"
    lifecycle_state: str = "UPLOADED"
    byte_size: float = 0.27
    checksum_ops: float = 2.1
    download_rate: float = 92.0
    version_num: float = 1.7
    labels: List[str] = field(default_factory=lambda: ["materials", "mat", "notification_dispatcher"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_mat(self) -> str:
        """Generate deterministic SHA-256 signature for StudyPacket."""
        raw_str = f"{self.materials_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.byte_size:.4f}|mat_notification_dispatcher_352"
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

class MaterialsNotificationDispatcherService:
    """Specialized Alert & Notification Dispatcher controller for Materials (MAT)."""

    def __init__(self, capacity: int = 452):
        self.capacity = capacity
        self._materials_notification_dispatcher_items: Dict[str, MaterialsNotificationDispatcherDescriptor] = {}
        self._materials_notification_dispatcher_events: List[str] = []

    def register_study_packet_mat(self, item: MaterialsNotificationDispatcherDescriptor) -> MaterialsNotificationDispatcherDescriptor:
        """Register StudyPacket descriptor inside Materials notification_dispatcher."""
        uid = item.materials_uid
        self._materials_notification_dispatcher_items[uid] = item
        self._materials_notification_dispatcher_events.append(f"MAT:NOTIFICATION_DISPATCHER:REG:{uid}")
        return item

    def summarize_asset_checksum_mat(self) -> Dict[str, Any]:
        """Summarize byte_size and checksum_ops across registered AssetChecksum records."""
        items = list(self._materials_notification_dispatcher_items.values())
        if not items:
            return {"domain": "materials", "archetype": "notification_dispatcher", "count": 0, "byte_size_avg": 0.0}
        avg_m0 = sum(getattr(it, "byte_size", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "checksum_ops", 0.0) for it in items) / len(items)
        return {
            "domain": "materials",
            "archetype": "notification_dispatcher",
            "count": len(items),
            "byte_size_avg": round(avg_m0, 4),
            "checksum_ops_avg": round(avg_m1, 4),
        }

@dataclass
class MaterialsNotificationDispatcherStudyPacketRecord:
    """Alert & Notification Dispatcher record for StudyPacket in Materials (MAT)."""
    study_packet_id: str
    materials_nodi_stage: str = "UPLOADED"
    byte_size_nodi: float = 5.2
    mat_nodi_study__tags: List[str] = field(default_factory=lambda: ["MAT", "nodi", "study_packet"])
    mat_nodi_study__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_study_packet_score_nodi(self, weight: float = 1.12) -> float:
        """Evaluate nodi weighted byte_size score for StudyPacket."""
        mat_nodi_study__raw = (self.byte_size_nodi * weight) + 2.2
        mat_nodi_study__clamped = max(3.0, min(102.0, mat_nodi_study__raw))
        return round(mat_nodi_study__clamped, 4)

    def validate_study_packet_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify StudyPacket notification_dispatcher invariants and byte_size bounds [3.0, 102.0]."""
        mat_nodi_study__issues: List[str] = []
        if not self.study_packet_id:
            mat_nodi_study__issues.append("MAT-nodi-01: missing study_packet_id")
        if self.byte_size_nodi < 3.0 or self.byte_size_nodi > 102.0:
            mat_nodi_study__issues.append(f"MAT-nodi-01: byte_size={self.byte_size_nodi} outside [3.0, 102.0]")
        if self.materials_nodi_stage not in MAT_NOTIFICATION_DISPATCHER_STATES:
            mat_nodi_study__issues.append(f"MAT-nodi-01: invalid stage {self.materials_nodi_stage}")
        return len(mat_nodi_study__issues) == 0, mat_nodi_study__issues


class MaterialsNotificationDispatcherStudyPacketProcessor:
    """Alert & Notification Dispatcher processor for StudyPacket within Materials (MAT)."""

    MAT_STUDY_PACKET_LIMIT = 102
    MAT_STUDY_PACKET_FACTOR = 1.12

    def __init__(self):
        self._mat_nodi_study__registry: Dict[str, MaterialsNotificationDispatcherStudyPacketRecord] = {}
        self._mat_nodi_study__audit: List[str] = []

    def upsert_study_packet_nodi(self, rec_id: str, value: float, stage: str = "UPLOADED") -> MaterialsNotificationDispatcherStudyPacketRecord:
        """Create or update StudyPacket record with byte_size in notification_dispatcher."""
        mat_nodi_study__rec = MaterialsNotificationDispatcherStudyPacketRecord(
            study_packet_id=rec_id,
            materials_nodi_stage=stage,
            byte_size_nodi=float(value),
        )
        self._mat_nodi_study__registry[rec_id] = mat_nodi_study__rec
        self._mat_nodi_study__audit.append(f"MAT:nodi:StudyPacket:{rec_id}={value:.2f}")
        return mat_nodi_study__rec

    def quantiles_study_packet_band(self, mat_nodi_study__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for StudyPacket byte_size."""
        if not mat_nodi_study__values:
            return {"entity": "StudyPacket", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        mat_nodi_study__sorted = sorted(round(v * self.MAT_STUDY_PACKET_FACTOR + 2.2, 4) for v in mat_nodi_study__values)
        mat_nodi_study__k = len(mat_nodi_study__sorted) - 1
        mat_nodi_study__p25 = mat_nodi_study__sorted[int(0.25 * mat_nodi_study__k)]
        mat_nodi_study__p50 = mat_nodi_study__sorted[int(0.50 * mat_nodi_study__k)]
        mat_nodi_study__p90 = mat_nodi_study__sorted[int(0.90 * mat_nodi_study__k)]
        return {
            "entity": "StudyPacket",
            "metric": "byte_size",
            "p25": mat_nodi_study__p25,
            "p50": mat_nodi_study__p50,
            "p90": mat_nodi_study__p90,
        }

    def filter_study_packet_above_nodi(self, min_byte_size: float = 3.0) -> List[MaterialsNotificationDispatcherStudyPacketRecord]:
        """Return StudyPacket records in notification_dispatcher where byte_size_nodi >= threshold."""
        return [r for r in self._mat_nodi_study__registry.values() if r.byte_size_nodi >= min_byte_size]

    def export_study_packet_snapshot_nodi(self) -> str:
        """Serialize StudyPacket notification_dispatcher registry state as JSON snapshot."""
        mat_nodi_study__rows = [
            {
                "id": r.study_packet_id,
                "stage": r.materials_nodi_stage,
                "byte_size": r.byte_size_nodi,
                "score": r.compute_study_packet_score_nodi(),
            }
            for r in self._mat_nodi_study__registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "notification_dispatcher", "entity": "StudyPacket", "rows": mat_nodi_study__rows}, indent=2)

@dataclass
class MaterialsNotificationDispatcherAssetChecksumRecord:
    """Alert & Notification Dispatcher record for AssetChecksum in Materials (MAT)."""
    asset_checksum_id: str
    materials_nodi_stage: str = "INDEXED"
    checksum_ops_nodi: float = 18.5
    mat_nodi_asset__tags: List[str] = field(default_factory=lambda: ["MAT", "nodi", "asset_checksum"])
    mat_nodi_asset__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_asset_checksum_score_nodi(self, weight: float = 1.29) -> float:
        """Evaluate nodi weighted checksum_ops score for AssetChecksum."""
        mat_nodi_asset__raw = (self.checksum_ops_nodi * weight) + 4.5
        mat_nodi_asset__clamped = max(14.0, min(131.0, mat_nodi_asset__raw))
        return round(mat_nodi_asset__clamped, 4)

    def validate_asset_checksum_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify AssetChecksum notification_dispatcher invariants and checksum_ops bounds [14.0, 131.0]."""
        mat_nodi_asset__issues: List[str] = []
        if not self.asset_checksum_id:
            mat_nodi_asset__issues.append("MAT-nodi-02: missing asset_checksum_id")
        if self.checksum_ops_nodi < 14.0 or self.checksum_ops_nodi > 131.0:
            mat_nodi_asset__issues.append(f"MAT-nodi-02: checksum_ops={self.checksum_ops_nodi} outside [14.0, 131.0]")
        if self.materials_nodi_stage not in MAT_NOTIFICATION_DISPATCHER_STATES:
            mat_nodi_asset__issues.append(f"MAT-nodi-02: invalid stage {self.materials_nodi_stage}")
        return len(mat_nodi_asset__issues) == 0, mat_nodi_asset__issues


class MaterialsNotificationDispatcherAssetChecksumProcessor:
    """Alert & Notification Dispatcher processor for AssetChecksum within Materials (MAT)."""

    MAT_ASSET_CHECKSUM_LIMIT = 131
    MAT_ASSET_CHECKSUM_FACTOR = 1.29

    def __init__(self):
        self._mat_nodi_asset__registry: Dict[str, MaterialsNotificationDispatcherAssetChecksumRecord] = {}
        self._mat_nodi_asset__audit: List[str] = []

    def upsert_asset_checksum_nodi(self, rec_id: str, value: float, stage: str = "INDEXED") -> MaterialsNotificationDispatcherAssetChecksumRecord:
        """Create or update AssetChecksum record with checksum_ops in notification_dispatcher."""
        mat_nodi_asset__rec = MaterialsNotificationDispatcherAssetChecksumRecord(
            asset_checksum_id=rec_id,
            materials_nodi_stage=stage,
            checksum_ops_nodi=float(value),
        )
        self._mat_nodi_asset__registry[rec_id] = mat_nodi_asset__rec
        self._mat_nodi_asset__audit.append(f"MAT:nodi:AssetChecksum:{rec_id}={value:.2f}")
        return mat_nodi_asset__rec

    def audit_asset_checksum_drift(self, mat_nodi_asset__obs: List[float]) -> Dict[str, Any]:
        """Evaluate AssetChecksum threshold drift and integrity digest."""
        mat_nodi_asset__breaches = [x for x in mat_nodi_asset__obs if x < 14.0 or x > 131.0]
        mat_nodi_asset__digest_src = f"MAT:nodi:AssetChecksum:{len(mat_nodi_asset__obs)}:{len(mat_nodi_asset__breaches)}"
        mat_nodi_asset__digest = hashlib.sha256(mat_nodi_asset__digest_src.encode("utf-8")).hexdigest()[:16]
        mat_nodi_asset__ratio = round(len(mat_nodi_asset__breaches) / float(len(mat_nodi_asset__obs)), 4) if mat_nodi_asset__obs else 0.0
        return {
            "entity": "AssetChecksum",
            "total": len(mat_nodi_asset__obs),
            "breaches": len(mat_nodi_asset__breaches),
            "breach_ratio": mat_nodi_asset__ratio,
            "digest": mat_nodi_asset__digest,
        }

    def filter_asset_checksum_above_nodi(self, min_checksum_ops: float = 17.5) -> List[MaterialsNotificationDispatcherAssetChecksumRecord]:
        """Return AssetChecksum records in notification_dispatcher where checksum_ops_nodi >= threshold."""
        return [r for r in self._mat_nodi_asset__registry.values() if r.checksum_ops_nodi >= min_checksum_ops]

    def export_asset_checksum_snapshot_nodi(self) -> str:
        """Serialize AssetChecksum notification_dispatcher registry state as JSON snapshot."""
        mat_nodi_asset__rows = [
            {
                "id": r.asset_checksum_id,
                "stage": r.materials_nodi_stage,
                "checksum_ops": r.checksum_ops_nodi,
                "score": r.compute_asset_checksum_score_nodi(),
            }
            for r in self._mat_nodi_asset__registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "notification_dispatcher", "entity": "AssetChecksum", "rows": mat_nodi_asset__rows}, indent=2)

@dataclass
class MaterialsNotificationDispatcherSnippetBundleRecord:
    """Alert & Notification Dispatcher record for SnippetBundle in Materials (MAT)."""
    snippet_bundle_id: str
    materials_nodi_stage: str = "SHARED"
    download_rate_nodi: float = 27.1
    mat_nodi_snippe_tags: List[str] = field(default_factory=lambda: ["MAT", "nodi", "snippet_bundle"])
    mat_nodi_snippe_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_snippet_bundle_score_nodi(self, weight: float = 1.46) -> float:
        """Evaluate nodi weighted download_rate score for SnippetBundle."""
        mat_nodi_snippe_raw = (self.download_rate_nodi * weight) + 2.1
        mat_nodi_snippe_clamped = max(25.0, min(160.0, mat_nodi_snippe_raw))
        return round(mat_nodi_snippe_clamped, 4)

    def validate_snippet_bundle_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify SnippetBundle notification_dispatcher invariants and download_rate bounds [25.0, 160.0]."""
        mat_nodi_snippe_issues: List[str] = []
        if not self.snippet_bundle_id:
            mat_nodi_snippe_issues.append("MAT-nodi-03: missing snippet_bundle_id")
        if self.download_rate_nodi < 25.0 or self.download_rate_nodi > 160.0:
            mat_nodi_snippe_issues.append(f"MAT-nodi-03: download_rate={self.download_rate_nodi} outside [25.0, 160.0]")
        if self.materials_nodi_stage not in MAT_NOTIFICATION_DISPATCHER_STATES:
            mat_nodi_snippe_issues.append(f"MAT-nodi-03: invalid stage {self.materials_nodi_stage}")
        return len(mat_nodi_snippe_issues) == 0, mat_nodi_snippe_issues


class MaterialsNotificationDispatcherSnippetBundleProcessor:
    """Alert & Notification Dispatcher processor for SnippetBundle within Materials (MAT)."""

    MAT_SNIPPET_BUNDLE_LIMIT = 160
    MAT_SNIPPET_BUNDLE_FACTOR = 1.46

    def __init__(self):
        self._mat_nodi_snippe_registry: Dict[str, MaterialsNotificationDispatcherSnippetBundleRecord] = {}
        self._mat_nodi_snippe_audit: List[str] = []

    def upsert_snippet_bundle_nodi(self, rec_id: str, value: float, stage: str = "SHARED") -> MaterialsNotificationDispatcherSnippetBundleRecord:
        """Create or update SnippetBundle record with download_rate in notification_dispatcher."""
        mat_nodi_snippe_rec = MaterialsNotificationDispatcherSnippetBundleRecord(
            snippet_bundle_id=rec_id,
            materials_nodi_stage=stage,
            download_rate_nodi=float(value),
        )
        self._mat_nodi_snippe_registry[rec_id] = mat_nodi_snippe_rec
        self._mat_nodi_snippe_audit.append(f"MAT:nodi:SnippetBundle:{rec_id}={value:.2f}")
        return mat_nodi_snippe_rec

    def entropy_snippet_bundle_buckets(self, mat_nodi_snippe_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for SnippetBundle."""
        if not mat_nodi_snippe_points:
            return {"entity": "SnippetBundle", "mode": "entropy_nodi", "entropy": 0.0, "bins": bins}
        mat_nodi_snippe_lo, mat_nodi_snippe_hi = min(mat_nodi_snippe_points), max(mat_nodi_snippe_points)
        mat_nodi_snippe_span = (mat_nodi_snippe_hi - mat_nodi_snippe_lo) or 1.0
        mat_nodi_snippe_hist = [0] * bins
        for mat_nodi_snippe_p in mat_nodi_snippe_points:
            mat_nodi_snippe_bi = min(bins - 1, int(((mat_nodi_snippe_p - mat_nodi_snippe_lo) / mat_nodi_snippe_span) * bins))
            mat_nodi_snippe_hist[mat_nodi_snippe_bi] += 1
        mat_nodi_snippe_tot = float(len(mat_nodi_snippe_points))
        mat_nodi_snippe_ent = -sum((c / mat_nodi_snippe_tot) * math.log2(c / mat_nodi_snippe_tot) for c in mat_nodi_snippe_hist if c > 0)
        return {
            "entity": "SnippetBundle",
            "bins": mat_nodi_snippe_hist,
            "entropy": round(mat_nodi_snippe_ent, 4),
        }

    def filter_snippet_bundle_above_nodi(self, min_download_rate: float = 32.0) -> List[MaterialsNotificationDispatcherSnippetBundleRecord]:
        """Return SnippetBundle records in notification_dispatcher where download_rate_nodi >= threshold."""
        return [r for r in self._mat_nodi_snippe_registry.values() if r.download_rate_nodi >= min_download_rate]

    def export_snippet_bundle_snapshot_nodi(self) -> str:
        """Serialize SnippetBundle notification_dispatcher registry state as JSON snapshot."""
        mat_nodi_snippe_rows = [
            {
                "id": r.snippet_bundle_id,
                "stage": r.materials_nodi_stage,
                "download_rate": r.download_rate_nodi,
                "score": r.compute_snippet_bundle_score_nodi(),
            }
            for r in self._mat_nodi_snippe_registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "notification_dispatcher", "entity": "SnippetBundle", "rows": mat_nodi_snippe_rows}, indent=2)

@dataclass
class MaterialsNotificationDispatcherSlideDeckRecord:
    """Alert & Notification Dispatcher record for SlideDeck in Materials (MAT)."""
    slide_deck_id: str
    materials_nodi_stage: str = "DEPRECATED"
    version_num_nodi: float = 15.4
    mat_nodi_slide__tags: List[str] = field(default_factory=lambda: ["MAT", "nodi", "slide_deck"])
    mat_nodi_slide__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_slide_deck_score_nodi(self, weight: float = 1.63) -> float:
        """Evaluate nodi weighted version_num score for SlideDeck."""
        mat_nodi_slide__raw = (self.version_num_nodi * weight) + 4.4
        mat_nodi_slide__clamped = max(11.0, min(189.0, mat_nodi_slide__raw))
        return round(mat_nodi_slide__clamped, 4)

    def validate_slide_deck_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify SlideDeck notification_dispatcher invariants and version_num bounds [11.0, 189.0]."""
        mat_nodi_slide__issues: List[str] = []
        if not self.slide_deck_id:
            mat_nodi_slide__issues.append("MAT-nodi-04: missing slide_deck_id")
        if self.version_num_nodi < 11.0 or self.version_num_nodi > 189.0:
            mat_nodi_slide__issues.append(f"MAT-nodi-04: version_num={self.version_num_nodi} outside [11.0, 189.0]")
        if self.materials_nodi_stage not in MAT_NOTIFICATION_DISPATCHER_STATES:
            mat_nodi_slide__issues.append(f"MAT-nodi-04: invalid stage {self.materials_nodi_stage}")
        return len(mat_nodi_slide__issues) == 0, mat_nodi_slide__issues


class MaterialsNotificationDispatcherSlideDeckProcessor:
    """Alert & Notification Dispatcher processor for SlideDeck within Materials (MAT)."""

    MAT_SLIDE_DECK_LIMIT = 189
    MAT_SLIDE_DECK_FACTOR = 1.63

    def __init__(self):
        self._mat_nodi_slide__registry: Dict[str, MaterialsNotificationDispatcherSlideDeckRecord] = {}
        self._mat_nodi_slide__audit: List[str] = []

    def upsert_slide_deck_nodi(self, rec_id: str, value: float, stage: str = "DEPRECATED") -> MaterialsNotificationDispatcherSlideDeckRecord:
        """Create or update SlideDeck record with version_num in notification_dispatcher."""
        mat_nodi_slide__rec = MaterialsNotificationDispatcherSlideDeckRecord(
            slide_deck_id=rec_id,
            materials_nodi_stage=stage,
            version_num_nodi=float(value),
        )
        self._mat_nodi_slide__registry[rec_id] = mat_nodi_slide__rec
        self._mat_nodi_slide__audit.append(f"MAT:nodi:SlideDeck:{rec_id}={value:.2f}")
        return mat_nodi_slide__rec

    def evaluate_slide_deck_cohort(self, mat_nodi_slide__samples: List[float]) -> Dict[str, Any]:
        """Compute SlideDeck cohort dispersion and z-score outlier count."""
        if not mat_nodi_slide__samples:
            return {"entity": "SlideDeck", "mode": "zscore_nodi", "count": 0, "mean": 0.0, "outliers": 0}
        mat_nodi_slide__scaled = [round((v * self.MAT_SLIDE_DECK_FACTOR) + 4.4, 4) for v in mat_nodi_slide__samples]
        mat_nodi_slide__n = len(mat_nodi_slide__scaled)
        mat_nodi_slide__mean = sum(mat_nodi_slide__scaled) / float(mat_nodi_slide__n)
        mat_nodi_slide__var = sum((x - mat_nodi_slide__mean) ** 2 for x in mat_nodi_slide__scaled) / float(mat_nodi_slide__n)
        mat_nodi_slide__std = math.sqrt(mat_nodi_slide__var) or 1e-6
        mat_nodi_slide__outliers = sum(1 for x in mat_nodi_slide__scaled if abs(x - mat_nodi_slide__mean) > 2.0 * mat_nodi_slide__std)
        return {
            "entity": "SlideDeck",
            "metric": "version_num",
            "count": mat_nodi_slide__n,
            "mean": round(mat_nodi_slide__mean, 4),
            "std_dev": round(mat_nodi_slide__std, 4),
            "outliers": mat_nodi_slide__outliers,
        }

    def filter_slide_deck_above_nodi(self, min_version_num: float = 21.5) -> List[MaterialsNotificationDispatcherSlideDeckRecord]:
        """Return SlideDeck records in notification_dispatcher where version_num_nodi >= threshold."""
        return [r for r in self._mat_nodi_slide__registry.values() if r.version_num_nodi >= min_version_num]

    def export_slide_deck_snapshot_nodi(self) -> str:
        """Serialize SlideDeck notification_dispatcher registry state as JSON snapshot."""
        mat_nodi_slide__rows = [
            {
                "id": r.slide_deck_id,
                "stage": r.materials_nodi_stage,
                "version_num": r.version_num_nodi,
                "score": r.compute_slide_deck_score_nodi(),
            }
            for r in self._mat_nodi_slide__registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "notification_dispatcher", "entity": "SlideDeck", "rows": mat_nodi_slide__rows}, indent=2)

@dataclass
class MaterialsNotificationDispatcherDownloadQuotaRecord:
    """Alert & Notification Dispatcher record for DownloadQuota in Materials (MAT)."""
    download_quota_id: str
    materials_nodi_stage: str = "UPLOADED"
    byte_size_nodi: float = 24.0
    mat_nodi_downlo_tags: List[str] = field(default_factory=lambda: ["MAT", "nodi", "download_quota"])
    mat_nodi_downlo_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_download_quota_score_nodi(self, weight: float = 1.8) -> float:
        """Evaluate nodi weighted byte_size score for DownloadQuota."""
        mat_nodi_downlo_raw = (self.byte_size_nodi * weight) + 2.0
        mat_nodi_downlo_clamped = max(22.0, min(68.0, mat_nodi_downlo_raw))
        return round(mat_nodi_downlo_clamped, 4)

    def validate_download_quota_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify DownloadQuota notification_dispatcher invariants and byte_size bounds [22.0, 68.0]."""
        mat_nodi_downlo_issues: List[str] = []
        if not self.download_quota_id:
            mat_nodi_downlo_issues.append("MAT-nodi-05: missing download_quota_id")
        if self.byte_size_nodi < 22.0 or self.byte_size_nodi > 68.0:
            mat_nodi_downlo_issues.append(f"MAT-nodi-05: byte_size={self.byte_size_nodi} outside [22.0, 68.0]")
        if self.materials_nodi_stage not in MAT_NOTIFICATION_DISPATCHER_STATES:
            mat_nodi_downlo_issues.append(f"MAT-nodi-05: invalid stage {self.materials_nodi_stage}")
        return len(mat_nodi_downlo_issues) == 0, mat_nodi_downlo_issues


class MaterialsNotificationDispatcherDownloadQuotaProcessor:
    """Alert & Notification Dispatcher processor for DownloadQuota within Materials (MAT)."""

    MAT_DOWNLOAD_QUOTA_LIMIT = 68
    MAT_DOWNLOAD_QUOTA_FACTOR = 1.8

    def __init__(self):
        self._mat_nodi_downlo_registry: Dict[str, MaterialsNotificationDispatcherDownloadQuotaRecord] = {}
        self._mat_nodi_downlo_audit: List[str] = []

    def upsert_download_quota_nodi(self, rec_id: str, value: float, stage: str = "UPLOADED") -> MaterialsNotificationDispatcherDownloadQuotaRecord:
        """Create or update DownloadQuota record with byte_size in notification_dispatcher."""
        mat_nodi_downlo_rec = MaterialsNotificationDispatcherDownloadQuotaRecord(
            download_quota_id=rec_id,
            materials_nodi_stage=stage,
            byte_size_nodi=float(value),
        )
        self._mat_nodi_downlo_registry[rec_id] = mat_nodi_downlo_rec
        self._mat_nodi_downlo_audit.append(f"MAT:nodi:DownloadQuota:{rec_id}={value:.2f}")
        return mat_nodi_downlo_rec

    def smooth_download_quota_series(self, mat_nodi_downlo_series: List[float], alpha: float = 0.71) -> Dict[str, Any]:
        """Apply exponential smoothing over DownloadQuota byte_size time series."""
        if not mat_nodi_downlo_series:
            return {"entity": "DownloadQuota", "mode": "ema_nodi", "ema": 0.0, "slope": 0.0}
        mat_nodi_downlo_ema = mat_nodi_downlo_series[0] * self.MAT_DOWNLOAD_QUOTA_FACTOR
        mat_nodi_downlo_prev = mat_nodi_downlo_ema
        for mat_nodi_downlo_pt in mat_nodi_downlo_series[1:]:
            mat_nodi_downlo_prev = mat_nodi_downlo_ema
            mat_nodi_downlo_adj = (mat_nodi_downlo_pt * self.MAT_DOWNLOAD_QUOTA_FACTOR) + 2.0
            mat_nodi_downlo_ema = (alpha * mat_nodi_downlo_adj) + ((1.0 - alpha) * mat_nodi_downlo_ema)
        return {
            "entity": "DownloadQuota",
            "metric": "byte_size",
            "ema": round(mat_nodi_downlo_ema, 4),
            "slope": round(mat_nodi_downlo_ema - mat_nodi_downlo_prev, 4),
        }

    def filter_download_quota_above_nodi(self, min_byte_size: float = 36.0) -> List[MaterialsNotificationDispatcherDownloadQuotaRecord]:
        """Return DownloadQuota records in notification_dispatcher where byte_size_nodi >= threshold."""
        return [r for r in self._mat_nodi_downlo_registry.values() if r.byte_size_nodi >= min_byte_size]

    def export_download_quota_snapshot_nodi(self) -> str:
        """Serialize DownloadQuota notification_dispatcher registry state as JSON snapshot."""
        mat_nodi_downlo_rows = [
            {
                "id": r.download_quota_id,
                "stage": r.materials_nodi_stage,
                "byte_size": r.byte_size_nodi,
                "score": r.compute_download_quota_score_nodi(),
            }
            for r in self._mat_nodi_downlo_registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "notification_dispatcher", "entity": "DownloadQuota", "rows": mat_nodi_downlo_rows}, indent=2)

@dataclass
class MaterialsNotificationDispatcherVersionTagRecord:
    """Alert & Notification Dispatcher record for VersionTag in Materials (MAT)."""
    version_tag_id: str
    materials_nodi_stage: str = "INDEXED"
    checksum_ops_nodi: float = 12.3
    mat_nodi_versio_tags: List[str] = field(default_factory=lambda: ["MAT", "nodi", "version_tag"])
    mat_nodi_versio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_version_tag_score_nodi(self, weight: float = 1.12) -> float:
        """Evaluate nodi weighted checksum_ops score for VersionTag."""
        mat_nodi_versio_raw = (self.checksum_ops_nodi * weight) + 4.3
        mat_nodi_versio_clamped = max(8.0, min(97.0, mat_nodi_versio_raw))
        return round(mat_nodi_versio_clamped, 4)

    def validate_version_tag_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify VersionTag notification_dispatcher invariants and checksum_ops bounds [8.0, 97.0]."""
        mat_nodi_versio_issues: List[str] = []
        if not self.version_tag_id:
            mat_nodi_versio_issues.append("MAT-nodi-06: missing version_tag_id")
        if self.checksum_ops_nodi < 8.0 or self.checksum_ops_nodi > 97.0:
            mat_nodi_versio_issues.append(f"MAT-nodi-06: checksum_ops={self.checksum_ops_nodi} outside [8.0, 97.0]")
        if self.materials_nodi_stage not in MAT_NOTIFICATION_DISPATCHER_STATES:
            mat_nodi_versio_issues.append(f"MAT-nodi-06: invalid stage {self.materials_nodi_stage}")
        return len(mat_nodi_versio_issues) == 0, mat_nodi_versio_issues


class MaterialsNotificationDispatcherVersionTagProcessor:
    """Alert & Notification Dispatcher processor for VersionTag within Materials (MAT)."""

    MAT_VERSION_TAG_LIMIT = 97
    MAT_VERSION_TAG_FACTOR = 1.12

    def __init__(self):
        self._mat_nodi_versio_registry: Dict[str, MaterialsNotificationDispatcherVersionTagRecord] = {}
        self._mat_nodi_versio_audit: List[str] = []

    def upsert_version_tag_nodi(self, rec_id: str, value: float, stage: str = "INDEXED") -> MaterialsNotificationDispatcherVersionTagRecord:
        """Create or update VersionTag record with checksum_ops in notification_dispatcher."""
        mat_nodi_versio_rec = MaterialsNotificationDispatcherVersionTagRecord(
            version_tag_id=rec_id,
            materials_nodi_stage=stage,
            checksum_ops_nodi=float(value),
        )
        self._mat_nodi_versio_registry[rec_id] = mat_nodi_versio_rec
        self._mat_nodi_versio_audit.append(f"MAT:nodi:VersionTag:{rec_id}={value:.2f}")
        return mat_nodi_versio_rec

    def quantiles_version_tag_band(self, mat_nodi_versio_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for VersionTag checksum_ops."""
        if not mat_nodi_versio_values:
            return {"entity": "VersionTag", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        mat_nodi_versio_sorted = sorted(round(v * self.MAT_VERSION_TAG_FACTOR + 4.3, 4) for v in mat_nodi_versio_values)
        mat_nodi_versio_k = len(mat_nodi_versio_sorted) - 1
        mat_nodi_versio_p25 = mat_nodi_versio_sorted[int(0.25 * mat_nodi_versio_k)]
        mat_nodi_versio_p50 = mat_nodi_versio_sorted[int(0.50 * mat_nodi_versio_k)]
        mat_nodi_versio_p90 = mat_nodi_versio_sorted[int(0.90 * mat_nodi_versio_k)]
        return {
            "entity": "VersionTag",
            "metric": "checksum_ops",
            "p25": mat_nodi_versio_p25,
            "p50": mat_nodi_versio_p50,
            "p90": mat_nodi_versio_p90,
        }

    def filter_version_tag_above_nodi(self, min_checksum_ops: float = 25.5) -> List[MaterialsNotificationDispatcherVersionTagRecord]:
        """Return VersionTag records in notification_dispatcher where checksum_ops_nodi >= threshold."""
        return [r for r in self._mat_nodi_versio_registry.values() if r.checksum_ops_nodi >= min_checksum_ops]

    def export_version_tag_snapshot_nodi(self) -> str:
        """Serialize VersionTag notification_dispatcher registry state as JSON snapshot."""
        mat_nodi_versio_rows = [
            {
                "id": r.version_tag_id,
                "stage": r.materials_nodi_stage,
                "checksum_ops": r.checksum_ops_nodi,
                "score": r.compute_version_tag_score_nodi(),
            }
            for r in self._mat_nodi_versio_registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "notification_dispatcher", "entity": "VersionTag", "rows": mat_nodi_versio_rows}, indent=2)
