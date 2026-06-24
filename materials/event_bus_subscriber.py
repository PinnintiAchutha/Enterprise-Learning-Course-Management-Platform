"""Enterprise LMS Materials: Domain Event Bus Subscriber.

Domain Code: MAT | Module: materials.event_bus_subscriber
Implements topic subscriptions, priority dispatch, and dead-letter handling for StudyPacket, AssetChecksum, and SnippetBundle.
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

MAT_EVENT_BUS_SUBSCRIBER_VERSION = "2.6.4"
MAT_EVENT_BUS_SUBSCRIBER_SEED = 254
MAT_EVENT_BUS_SUBSCRIBER_STATES = ('UPLOADED', 'INDEXED', 'SHARED', 'DEPRECATED')
MAT_EVENT_BUS_SUBSCRIBER_METRICS = ('byte_size', 'checksum_ops', 'download_rate', 'version_num')


@dataclass
class MaterialsEventBusSubscriberDescriptor:
    """Typed descriptor for Materials StudyPacket (MAT)."""
    materials_uid: str = field(default_factory=lambda: f"MAT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "StudyPacket"
    lifecycle_state: str = "UPLOADED"
    byte_size: float = 0.29
    checksum_ops: float = 1.7
    download_rate: float = 84.0
    version_num: float = 2.1
    labels: List[str] = field(default_factory=lambda: ["materials", "mat", "event_bus_subscriber"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_mat(self) -> str:
        """Generate deterministic SHA-256 signature for StudyPacket."""
        raw_str = f"{self.materials_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.byte_size:.4f}|mat_event_bus_subscriber_254"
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

class MaterialsEventBusSubscriberService:
    """Specialized Domain Event Bus Subscriber controller for Materials (MAT)."""

    def __init__(self, capacity: int = 354):
        self.capacity = capacity
        self._materials_event_bus_subscriber_items: Dict[str, MaterialsEventBusSubscriberDescriptor] = {}
        self._materials_event_bus_subscriber_events: List[str] = []

    def register_study_packet_mat(self, item: MaterialsEventBusSubscriberDescriptor) -> MaterialsEventBusSubscriberDescriptor:
        """Register StudyPacket descriptor inside Materials event_bus_subscriber."""
        uid = item.materials_uid
        self._materials_event_bus_subscriber_items[uid] = item
        self._materials_event_bus_subscriber_events.append(f"MAT:EVENT_BUS_SUBSCRIBER:REG:{uid}")
        return item

    def summarize_asset_checksum_mat(self) -> Dict[str, Any]:
        """Summarize byte_size and checksum_ops across registered AssetChecksum records."""
        items = list(self._materials_event_bus_subscriber_items.values())
        if not items:
            return {"domain": "materials", "archetype": "event_bus_subscriber", "count": 0, "byte_size_avg": 0.0}
        avg_m0 = sum(getattr(it, "byte_size", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "checksum_ops", 0.0) for it in items) / len(items)
        return {
            "domain": "materials",
            "archetype": "event_bus_subscriber",
            "count": len(items),
            "byte_size_avg": round(avg_m0, 4),
            "checksum_ops_avg": round(avg_m1, 4),
        }

@dataclass
class MaterialsEventBusSubscriberStudyPacketRecord:
    """Domain Event Bus Subscriber record for StudyPacket in Materials (MAT)."""
    study_packet_id: str
    materials_evbusu_stage: str = "UPLOADED"
    byte_size_evbusu: float = 6.0
    mat_evbusu_study__tags: List[str] = field(default_factory=lambda: ["MAT", "evbusu", "study_packet"])
    mat_evbusu_study__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_study_packet_score_evbusu(self, weight: float = 1.84) -> float:
        """Evaluate evbusu weighted byte_size score for StudyPacket."""
        mat_evbusu_study__raw = (self.byte_size_evbusu * weight) + 1.0
        mat_evbusu_study__clamped = max(5.0, min(154.0, mat_evbusu_study__raw))
        return round(mat_evbusu_study__clamped, 4)

    def validate_study_packet_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify StudyPacket event_bus_subscriber invariants and byte_size bounds [5.0, 154.0]."""
        mat_evbusu_study__issues: List[str] = []
        if not self.study_packet_id:
            mat_evbusu_study__issues.append("MAT-evbusu-01: missing study_packet_id")
        if self.byte_size_evbusu < 5.0 or self.byte_size_evbusu > 154.0:
            mat_evbusu_study__issues.append(f"MAT-evbusu-01: byte_size={self.byte_size_evbusu} outside [5.0, 154.0]")
        if self.materials_evbusu_stage not in MAT_EVENT_BUS_SUBSCRIBER_STATES:
            mat_evbusu_study__issues.append(f"MAT-evbusu-01: invalid stage {self.materials_evbusu_stage}")
        return len(mat_evbusu_study__issues) == 0, mat_evbusu_study__issues


class MaterialsEventBusSubscriberStudyPacketProcessor:
    """Domain Event Bus Subscriber processor for StudyPacket within Materials (MAT)."""

    MAT_STUDY_PACKET_LIMIT = 154
    MAT_STUDY_PACKET_FACTOR = 1.84

    def __init__(self):
        self._mat_evbusu_study__registry: Dict[str, MaterialsEventBusSubscriberStudyPacketRecord] = {}
        self._mat_evbusu_study__audit: List[str] = []

    def upsert_study_packet_evbusu(self, rec_id: str, value: float, stage: str = "UPLOADED") -> MaterialsEventBusSubscriberStudyPacketRecord:
        """Create or update StudyPacket record with byte_size in event_bus_subscriber."""
        mat_evbusu_study__rec = MaterialsEventBusSubscriberStudyPacketRecord(
            study_packet_id=rec_id,
            materials_evbusu_stage=stage,
            byte_size_evbusu=float(value),
        )
        self._mat_evbusu_study__registry[rec_id] = mat_evbusu_study__rec
        self._mat_evbusu_study__audit.append(f"MAT:evbusu:StudyPacket:{rec_id}={value:.2f}")
        return mat_evbusu_study__rec

    def audit_study_packet_drift(self, mat_evbusu_study__obs: List[float]) -> Dict[str, Any]:
        """Evaluate StudyPacket threshold drift and integrity digest."""
        mat_evbusu_study__breaches = [x for x in mat_evbusu_study__obs if x < 5.0 or x > 154.0]
        mat_evbusu_study__digest_src = f"MAT:evbusu:StudyPacket:{len(mat_evbusu_study__obs)}:{len(mat_evbusu_study__breaches)}"
        mat_evbusu_study__digest = hashlib.sha256(mat_evbusu_study__digest_src.encode("utf-8")).hexdigest()[:16]
        mat_evbusu_study__ratio = round(len(mat_evbusu_study__breaches) / float(len(mat_evbusu_study__obs)), 4) if mat_evbusu_study__obs else 0.0
        return {
            "entity": "StudyPacket",
            "total": len(mat_evbusu_study__obs),
            "breaches": len(mat_evbusu_study__breaches),
            "breach_ratio": mat_evbusu_study__ratio,
            "digest": mat_evbusu_study__digest,
        }

    def filter_study_packet_above_evbusu(self, min_byte_size: float = 5.0) -> List[MaterialsEventBusSubscriberStudyPacketRecord]:
        """Return StudyPacket records in event_bus_subscriber where byte_size_evbusu >= threshold."""
        return [r for r in self._mat_evbusu_study__registry.values() if r.byte_size_evbusu >= min_byte_size]

    def export_study_packet_snapshot_evbusu(self) -> str:
        """Serialize StudyPacket event_bus_subscriber registry state as JSON snapshot."""
        mat_evbusu_study__rows = [
            {
                "id": r.study_packet_id,
                "stage": r.materials_evbusu_stage,
                "byte_size": r.byte_size_evbusu,
                "score": r.compute_study_packet_score_evbusu(),
            }
            for r in self._mat_evbusu_study__registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "event_bus_subscriber", "entity": "StudyPacket", "rows": mat_evbusu_study__rows}, indent=2)

@dataclass
class MaterialsEventBusSubscriberAssetChecksumRecord:
    """Domain Event Bus Subscriber record for AssetChecksum in Materials (MAT)."""
    asset_checksum_id: str
    materials_evbusu_stage: str = "INDEXED"
    checksum_ops_evbusu: float = 18.9
    mat_evbusu_asset__tags: List[str] = field(default_factory=lambda: ["MAT", "evbusu", "asset_checksum"])
    mat_evbusu_asset__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_asset_checksum_score_evbusu(self, weight: float = 1.16) -> float:
        """Evaluate evbusu weighted checksum_ops score for AssetChecksum."""
        mat_evbusu_asset__raw = (self.checksum_ops_evbusu * weight) + 2.9
        mat_evbusu_asset__clamped = max(16.0, min(183.0, mat_evbusu_asset__raw))
        return round(mat_evbusu_asset__clamped, 4)

    def validate_asset_checksum_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify AssetChecksum event_bus_subscriber invariants and checksum_ops bounds [16.0, 183.0]."""
        mat_evbusu_asset__issues: List[str] = []
        if not self.asset_checksum_id:
            mat_evbusu_asset__issues.append("MAT-evbusu-02: missing asset_checksum_id")
        if self.checksum_ops_evbusu < 16.0 or self.checksum_ops_evbusu > 183.0:
            mat_evbusu_asset__issues.append(f"MAT-evbusu-02: checksum_ops={self.checksum_ops_evbusu} outside [16.0, 183.0]")
        if self.materials_evbusu_stage not in MAT_EVENT_BUS_SUBSCRIBER_STATES:
            mat_evbusu_asset__issues.append(f"MAT-evbusu-02: invalid stage {self.materials_evbusu_stage}")
        return len(mat_evbusu_asset__issues) == 0, mat_evbusu_asset__issues


class MaterialsEventBusSubscriberAssetChecksumProcessor:
    """Domain Event Bus Subscriber processor for AssetChecksum within Materials (MAT)."""

    MAT_ASSET_CHECKSUM_LIMIT = 183
    MAT_ASSET_CHECKSUM_FACTOR = 1.16

    def __init__(self):
        self._mat_evbusu_asset__registry: Dict[str, MaterialsEventBusSubscriberAssetChecksumRecord] = {}
        self._mat_evbusu_asset__audit: List[str] = []

    def upsert_asset_checksum_evbusu(self, rec_id: str, value: float, stage: str = "INDEXED") -> MaterialsEventBusSubscriberAssetChecksumRecord:
        """Create or update AssetChecksum record with checksum_ops in event_bus_subscriber."""
        mat_evbusu_asset__rec = MaterialsEventBusSubscriberAssetChecksumRecord(
            asset_checksum_id=rec_id,
            materials_evbusu_stage=stage,
            checksum_ops_evbusu=float(value),
        )
        self._mat_evbusu_asset__registry[rec_id] = mat_evbusu_asset__rec
        self._mat_evbusu_asset__audit.append(f"MAT:evbusu:AssetChecksum:{rec_id}={value:.2f}")
        return mat_evbusu_asset__rec

    def entropy_asset_checksum_buckets(self, mat_evbusu_asset__points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for AssetChecksum."""
        if not mat_evbusu_asset__points:
            return {"entity": "AssetChecksum", "mode": "entropy_evbusu", "entropy": 0.0, "bins": bins}
        mat_evbusu_asset__lo, mat_evbusu_asset__hi = min(mat_evbusu_asset__points), max(mat_evbusu_asset__points)
        mat_evbusu_asset__span = (mat_evbusu_asset__hi - mat_evbusu_asset__lo) or 1.0
        mat_evbusu_asset__hist = [0] * bins
        for mat_evbusu_asset__p in mat_evbusu_asset__points:
            mat_evbusu_asset__bi = min(bins - 1, int(((mat_evbusu_asset__p - mat_evbusu_asset__lo) / mat_evbusu_asset__span) * bins))
            mat_evbusu_asset__hist[mat_evbusu_asset__bi] += 1
        mat_evbusu_asset__tot = float(len(mat_evbusu_asset__points))
        mat_evbusu_asset__ent = -sum((c / mat_evbusu_asset__tot) * math.log2(c / mat_evbusu_asset__tot) for c in mat_evbusu_asset__hist if c > 0)
        return {
            "entity": "AssetChecksum",
            "bins": mat_evbusu_asset__hist,
            "entropy": round(mat_evbusu_asset__ent, 4),
        }

    def filter_asset_checksum_above_evbusu(self, min_checksum_ops: float = 19.5) -> List[MaterialsEventBusSubscriberAssetChecksumRecord]:
        """Return AssetChecksum records in event_bus_subscriber where checksum_ops_evbusu >= threshold."""
        return [r for r in self._mat_evbusu_asset__registry.values() if r.checksum_ops_evbusu >= min_checksum_ops]

    def export_asset_checksum_snapshot_evbusu(self) -> str:
        """Serialize AssetChecksum event_bus_subscriber registry state as JSON snapshot."""
        mat_evbusu_asset__rows = [
            {
                "id": r.asset_checksum_id,
                "stage": r.materials_evbusu_stage,
                "checksum_ops": r.checksum_ops_evbusu,
                "score": r.compute_asset_checksum_score_evbusu(),
            }
            for r in self._mat_evbusu_asset__registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "event_bus_subscriber", "entity": "AssetChecksum", "rows": mat_evbusu_asset__rows}, indent=2)

@dataclass
class MaterialsEventBusSubscriberSnippetBundleRecord:
    """Domain Event Bus Subscriber record for SnippetBundle in Materials (MAT)."""
    snippet_bundle_id: str
    materials_evbusu_stage: str = "SHARED"
    download_rate_evbusu: float = 2.1
    mat_evbusu_snippe_tags: List[str] = field(default_factory=lambda: ["MAT", "evbusu", "snippet_bundle"])
    mat_evbusu_snippe_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_snippet_bundle_score_evbusu(self, weight: float = 1.33) -> float:
        """Evaluate evbusu weighted download_rate score for SnippetBundle."""
        mat_evbusu_snippe_raw = (self.download_rate_evbusu * weight) + 0.1
        mat_evbusu_snippe_clamped = max(2.0, min(62.0, mat_evbusu_snippe_raw))
        return round(mat_evbusu_snippe_clamped, 4)

    def validate_snippet_bundle_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify SnippetBundle event_bus_subscriber invariants and download_rate bounds [2.0, 62.0]."""
        mat_evbusu_snippe_issues: List[str] = []
        if not self.snippet_bundle_id:
            mat_evbusu_snippe_issues.append("MAT-evbusu-03: missing snippet_bundle_id")
        if self.download_rate_evbusu < 2.0 or self.download_rate_evbusu > 62.0:
            mat_evbusu_snippe_issues.append(f"MAT-evbusu-03: download_rate={self.download_rate_evbusu} outside [2.0, 62.0]")
        if self.materials_evbusu_stage not in MAT_EVENT_BUS_SUBSCRIBER_STATES:
            mat_evbusu_snippe_issues.append(f"MAT-evbusu-03: invalid stage {self.materials_evbusu_stage}")
        return len(mat_evbusu_snippe_issues) == 0, mat_evbusu_snippe_issues


class MaterialsEventBusSubscriberSnippetBundleProcessor:
    """Domain Event Bus Subscriber processor for SnippetBundle within Materials (MAT)."""

    MAT_SNIPPET_BUNDLE_LIMIT = 62
    MAT_SNIPPET_BUNDLE_FACTOR = 1.33

    def __init__(self):
        self._mat_evbusu_snippe_registry: Dict[str, MaterialsEventBusSubscriberSnippetBundleRecord] = {}
        self._mat_evbusu_snippe_audit: List[str] = []

    def upsert_snippet_bundle_evbusu(self, rec_id: str, value: float, stage: str = "SHARED") -> MaterialsEventBusSubscriberSnippetBundleRecord:
        """Create or update SnippetBundle record with download_rate in event_bus_subscriber."""
        mat_evbusu_snippe_rec = MaterialsEventBusSubscriberSnippetBundleRecord(
            snippet_bundle_id=rec_id,
            materials_evbusu_stage=stage,
            download_rate_evbusu=float(value),
        )
        self._mat_evbusu_snippe_registry[rec_id] = mat_evbusu_snippe_rec
        self._mat_evbusu_snippe_audit.append(f"MAT:evbusu:SnippetBundle:{rec_id}={value:.2f}")
        return mat_evbusu_snippe_rec

    def evaluate_snippet_bundle_cohort(self, mat_evbusu_snippe_samples: List[float]) -> Dict[str, Any]:
        """Compute SnippetBundle cohort dispersion and z-score outlier count."""
        if not mat_evbusu_snippe_samples:
            return {"entity": "SnippetBundle", "mode": "zscore_evbusu", "count": 0, "mean": 0.0, "outliers": 0}
        mat_evbusu_snippe_scaled = [round((v * self.MAT_SNIPPET_BUNDLE_FACTOR) + 0.1, 4) for v in mat_evbusu_snippe_samples]
        mat_evbusu_snippe_n = len(mat_evbusu_snippe_scaled)
        mat_evbusu_snippe_mean = sum(mat_evbusu_snippe_scaled) / float(mat_evbusu_snippe_n)
        mat_evbusu_snippe_var = sum((x - mat_evbusu_snippe_mean) ** 2 for x in mat_evbusu_snippe_scaled) / float(mat_evbusu_snippe_n)
        mat_evbusu_snippe_std = math.sqrt(mat_evbusu_snippe_var) or 1e-6
        mat_evbusu_snippe_outliers = sum(1 for x in mat_evbusu_snippe_scaled if abs(x - mat_evbusu_snippe_mean) > 2.0 * mat_evbusu_snippe_std)
        return {
            "entity": "SnippetBundle",
            "metric": "download_rate",
            "count": mat_evbusu_snippe_n,
            "mean": round(mat_evbusu_snippe_mean, 4),
            "std_dev": round(mat_evbusu_snippe_std, 4),
            "outliers": mat_evbusu_snippe_outliers,
        }

    def filter_snippet_bundle_above_evbusu(self, min_download_rate: float = 9.0) -> List[MaterialsEventBusSubscriberSnippetBundleRecord]:
        """Return SnippetBundle records in event_bus_subscriber where download_rate_evbusu >= threshold."""
        return [r for r in self._mat_evbusu_snippe_registry.values() if r.download_rate_evbusu >= min_download_rate]

    def export_snippet_bundle_snapshot_evbusu(self) -> str:
        """Serialize SnippetBundle event_bus_subscriber registry state as JSON snapshot."""
        mat_evbusu_snippe_rows = [
            {
                "id": r.snippet_bundle_id,
                "stage": r.materials_evbusu_stage,
                "download_rate": r.download_rate_evbusu,
                "score": r.compute_snippet_bundle_score_evbusu(),
            }
            for r in self._mat_evbusu_snippe_registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "event_bus_subscriber", "entity": "SnippetBundle", "rows": mat_evbusu_snippe_rows}, indent=2)

@dataclass
class MaterialsEventBusSubscriberSlideDeckRecord:
    """Domain Event Bus Subscriber record for SlideDeck in Materials (MAT)."""
    slide_deck_id: str
    materials_evbusu_stage: str = "DEPRECATED"
    version_num_evbusu: float = 15.0
    mat_evbusu_slide__tags: List[str] = field(default_factory=lambda: ["MAT", "evbusu", "slide_deck"])
    mat_evbusu_slide__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_slide_deck_score_evbusu(self, weight: float = 1.5) -> float:
        """Evaluate evbusu weighted version_num score for SlideDeck."""
        mat_evbusu_slide__raw = (self.version_num_evbusu * weight) + 2.0
        mat_evbusu_slide__clamped = max(13.0, min(91.0, mat_evbusu_slide__raw))
        return round(mat_evbusu_slide__clamped, 4)

    def validate_slide_deck_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify SlideDeck event_bus_subscriber invariants and version_num bounds [13.0, 91.0]."""
        mat_evbusu_slide__issues: List[str] = []
        if not self.slide_deck_id:
            mat_evbusu_slide__issues.append("MAT-evbusu-04: missing slide_deck_id")
        if self.version_num_evbusu < 13.0 or self.version_num_evbusu > 91.0:
            mat_evbusu_slide__issues.append(f"MAT-evbusu-04: version_num={self.version_num_evbusu} outside [13.0, 91.0]")
        if self.materials_evbusu_stage not in MAT_EVENT_BUS_SUBSCRIBER_STATES:
            mat_evbusu_slide__issues.append(f"MAT-evbusu-04: invalid stage {self.materials_evbusu_stage}")
        return len(mat_evbusu_slide__issues) == 0, mat_evbusu_slide__issues


class MaterialsEventBusSubscriberSlideDeckProcessor:
    """Domain Event Bus Subscriber processor for SlideDeck within Materials (MAT)."""

    MAT_SLIDE_DECK_LIMIT = 91
    MAT_SLIDE_DECK_FACTOR = 1.5

    def __init__(self):
        self._mat_evbusu_slide__registry: Dict[str, MaterialsEventBusSubscriberSlideDeckRecord] = {}
        self._mat_evbusu_slide__audit: List[str] = []

    def upsert_slide_deck_evbusu(self, rec_id: str, value: float, stage: str = "DEPRECATED") -> MaterialsEventBusSubscriberSlideDeckRecord:
        """Create or update SlideDeck record with version_num in event_bus_subscriber."""
        mat_evbusu_slide__rec = MaterialsEventBusSubscriberSlideDeckRecord(
            slide_deck_id=rec_id,
            materials_evbusu_stage=stage,
            version_num_evbusu=float(value),
        )
        self._mat_evbusu_slide__registry[rec_id] = mat_evbusu_slide__rec
        self._mat_evbusu_slide__audit.append(f"MAT:evbusu:SlideDeck:{rec_id}={value:.2f}")
        return mat_evbusu_slide__rec

    def smooth_slide_deck_series(self, mat_evbusu_slide__series: List[float], alpha: float = 0.32) -> Dict[str, Any]:
        """Apply exponential smoothing over SlideDeck version_num time series."""
        if not mat_evbusu_slide__series:
            return {"entity": "SlideDeck", "mode": "ema_evbusu", "ema": 0.0, "slope": 0.0}
        mat_evbusu_slide__ema = mat_evbusu_slide__series[0] * self.MAT_SLIDE_DECK_FACTOR
        mat_evbusu_slide__prev = mat_evbusu_slide__ema
        for mat_evbusu_slide__pt in mat_evbusu_slide__series[1:]:
            mat_evbusu_slide__prev = mat_evbusu_slide__ema
            mat_evbusu_slide__adj = (mat_evbusu_slide__pt * self.MAT_SLIDE_DECK_FACTOR) + 2.0
            mat_evbusu_slide__ema = (alpha * mat_evbusu_slide__adj) + ((1.0 - alpha) * mat_evbusu_slide__ema)
        return {
            "entity": "SlideDeck",
            "metric": "version_num",
            "ema": round(mat_evbusu_slide__ema, 4),
            "slope": round(mat_evbusu_slide__ema - mat_evbusu_slide__prev, 4),
        }

    def filter_slide_deck_above_evbusu(self, min_version_num: float = 23.5) -> List[MaterialsEventBusSubscriberSlideDeckRecord]:
        """Return SlideDeck records in event_bus_subscriber where version_num_evbusu >= threshold."""
        return [r for r in self._mat_evbusu_slide__registry.values() if r.version_num_evbusu >= min_version_num]

    def export_slide_deck_snapshot_evbusu(self) -> str:
        """Serialize SlideDeck event_bus_subscriber registry state as JSON snapshot."""
        mat_evbusu_slide__rows = [
            {
                "id": r.slide_deck_id,
                "stage": r.materials_evbusu_stage,
                "version_num": r.version_num_evbusu,
                "score": r.compute_slide_deck_score_evbusu(),
            }
            for r in self._mat_evbusu_slide__registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "event_bus_subscriber", "entity": "SlideDeck", "rows": mat_evbusu_slide__rows}, indent=2)

@dataclass
class MaterialsEventBusSubscriberDownloadQuotaRecord:
    """Domain Event Bus Subscriber record for DownloadQuota in Materials (MAT)."""
    download_quota_id: str
    materials_evbusu_stage: str = "UPLOADED"
    byte_size_evbusu: float = 27.9
    mat_evbusu_downlo_tags: List[str] = field(default_factory=lambda: ["MAT", "evbusu", "download_quota"])
    mat_evbusu_downlo_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_download_quota_score_evbusu(self, weight: float = 1.67) -> float:
        """Evaluate evbusu weighted byte_size score for DownloadQuota."""
        mat_evbusu_downlo_raw = (self.byte_size_evbusu * weight) + 3.9
        mat_evbusu_downlo_clamped = max(24.0, min(120.0, mat_evbusu_downlo_raw))
        return round(mat_evbusu_downlo_clamped, 4)

    def validate_download_quota_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify DownloadQuota event_bus_subscriber invariants and byte_size bounds [24.0, 120.0]."""
        mat_evbusu_downlo_issues: List[str] = []
        if not self.download_quota_id:
            mat_evbusu_downlo_issues.append("MAT-evbusu-05: missing download_quota_id")
        if self.byte_size_evbusu < 24.0 or self.byte_size_evbusu > 120.0:
            mat_evbusu_downlo_issues.append(f"MAT-evbusu-05: byte_size={self.byte_size_evbusu} outside [24.0, 120.0]")
        if self.materials_evbusu_stage not in MAT_EVENT_BUS_SUBSCRIBER_STATES:
            mat_evbusu_downlo_issues.append(f"MAT-evbusu-05: invalid stage {self.materials_evbusu_stage}")
        return len(mat_evbusu_downlo_issues) == 0, mat_evbusu_downlo_issues


class MaterialsEventBusSubscriberDownloadQuotaProcessor:
    """Domain Event Bus Subscriber processor for DownloadQuota within Materials (MAT)."""

    MAT_DOWNLOAD_QUOTA_LIMIT = 120
    MAT_DOWNLOAD_QUOTA_FACTOR = 1.67

    def __init__(self):
        self._mat_evbusu_downlo_registry: Dict[str, MaterialsEventBusSubscriberDownloadQuotaRecord] = {}
        self._mat_evbusu_downlo_audit: List[str] = []

    def upsert_download_quota_evbusu(self, rec_id: str, value: float, stage: str = "UPLOADED") -> MaterialsEventBusSubscriberDownloadQuotaRecord:
        """Create or update DownloadQuota record with byte_size in event_bus_subscriber."""
        mat_evbusu_downlo_rec = MaterialsEventBusSubscriberDownloadQuotaRecord(
            download_quota_id=rec_id,
            materials_evbusu_stage=stage,
            byte_size_evbusu=float(value),
        )
        self._mat_evbusu_downlo_registry[rec_id] = mat_evbusu_downlo_rec
        self._mat_evbusu_downlo_audit.append(f"MAT:evbusu:DownloadQuota:{rec_id}={value:.2f}")
        return mat_evbusu_downlo_rec

    def quantiles_download_quota_band(self, mat_evbusu_downlo_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for DownloadQuota byte_size."""
        if not mat_evbusu_downlo_values:
            return {"entity": "DownloadQuota", "mode": "quantile_evbusu", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        mat_evbusu_downlo_sorted = sorted(round(v * self.MAT_DOWNLOAD_QUOTA_FACTOR + 3.9, 4) for v in mat_evbusu_downlo_values)
        mat_evbusu_downlo_k = len(mat_evbusu_downlo_sorted) - 1
        mat_evbusu_downlo_p25 = mat_evbusu_downlo_sorted[int(0.25 * mat_evbusu_downlo_k)]
        mat_evbusu_downlo_p50 = mat_evbusu_downlo_sorted[int(0.50 * mat_evbusu_downlo_k)]
        mat_evbusu_downlo_p90 = mat_evbusu_downlo_sorted[int(0.90 * mat_evbusu_downlo_k)]
        return {
            "entity": "DownloadQuota",
            "metric": "byte_size",
            "p25": mat_evbusu_downlo_p25,
            "p50": mat_evbusu_downlo_p50,
            "p90": mat_evbusu_downlo_p90,
        }

    def filter_download_quota_above_evbusu(self, min_byte_size: float = 38.0) -> List[MaterialsEventBusSubscriberDownloadQuotaRecord]:
        """Return DownloadQuota records in event_bus_subscriber where byte_size_evbusu >= threshold."""
        return [r for r in self._mat_evbusu_downlo_registry.values() if r.byte_size_evbusu >= min_byte_size]

    def export_download_quota_snapshot_evbusu(self) -> str:
        """Serialize DownloadQuota event_bus_subscriber registry state as JSON snapshot."""
        mat_evbusu_downlo_rows = [
            {
                "id": r.download_quota_id,
                "stage": r.materials_evbusu_stage,
                "byte_size": r.byte_size_evbusu,
                "score": r.compute_download_quota_score_evbusu(),
            }
            for r in self._mat_evbusu_downlo_registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "event_bus_subscriber", "entity": "DownloadQuota", "rows": mat_evbusu_downlo_rows}, indent=2)

@dataclass
class MaterialsEventBusSubscriberVersionTagRecord:
    """Domain Event Bus Subscriber record for VersionTag in Materials (MAT)."""
    version_tag_id: str
    materials_evbusu_stage: str = "INDEXED"
    checksum_ops_evbusu: float = 11.1
    mat_evbusu_versio_tags: List[str] = field(default_factory=lambda: ["MAT", "evbusu", "version_tag"])
    mat_evbusu_versio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_version_tag_score_evbusu(self, weight: float = 1.84) -> float:
        """Evaluate evbusu weighted checksum_ops score for VersionTag."""
        mat_evbusu_versio_raw = (self.checksum_ops_evbusu * weight) + 1.1
        mat_evbusu_versio_clamped = max(10.0, min(149.0, mat_evbusu_versio_raw))
        return round(mat_evbusu_versio_clamped, 4)

    def validate_version_tag_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify VersionTag event_bus_subscriber invariants and checksum_ops bounds [10.0, 149.0]."""
        mat_evbusu_versio_issues: List[str] = []
        if not self.version_tag_id:
            mat_evbusu_versio_issues.append("MAT-evbusu-06: missing version_tag_id")
        if self.checksum_ops_evbusu < 10.0 or self.checksum_ops_evbusu > 149.0:
            mat_evbusu_versio_issues.append(f"MAT-evbusu-06: checksum_ops={self.checksum_ops_evbusu} outside [10.0, 149.0]")
        if self.materials_evbusu_stage not in MAT_EVENT_BUS_SUBSCRIBER_STATES:
            mat_evbusu_versio_issues.append(f"MAT-evbusu-06: invalid stage {self.materials_evbusu_stage}")
        return len(mat_evbusu_versio_issues) == 0, mat_evbusu_versio_issues


class MaterialsEventBusSubscriberVersionTagProcessor:
    """Domain Event Bus Subscriber processor for VersionTag within Materials (MAT)."""

    MAT_VERSION_TAG_LIMIT = 149
    MAT_VERSION_TAG_FACTOR = 1.84

    def __init__(self):
        self._mat_evbusu_versio_registry: Dict[str, MaterialsEventBusSubscriberVersionTagRecord] = {}
        self._mat_evbusu_versio_audit: List[str] = []

    def upsert_version_tag_evbusu(self, rec_id: str, value: float, stage: str = "INDEXED") -> MaterialsEventBusSubscriberVersionTagRecord:
        """Create or update VersionTag record with checksum_ops in event_bus_subscriber."""
        mat_evbusu_versio_rec = MaterialsEventBusSubscriberVersionTagRecord(
            version_tag_id=rec_id,
            materials_evbusu_stage=stage,
            checksum_ops_evbusu=float(value),
        )
        self._mat_evbusu_versio_registry[rec_id] = mat_evbusu_versio_rec
        self._mat_evbusu_versio_audit.append(f"MAT:evbusu:VersionTag:{rec_id}={value:.2f}")
        return mat_evbusu_versio_rec

    def audit_version_tag_drift(self, mat_evbusu_versio_obs: List[float]) -> Dict[str, Any]:
        """Evaluate VersionTag threshold drift and integrity digest."""
        mat_evbusu_versio_breaches = [x for x in mat_evbusu_versio_obs if x < 10.0 or x > 149.0]
        mat_evbusu_versio_digest_src = f"MAT:evbusu:VersionTag:{len(mat_evbusu_versio_obs)}:{len(mat_evbusu_versio_breaches)}"
        mat_evbusu_versio_digest = hashlib.sha256(mat_evbusu_versio_digest_src.encode("utf-8")).hexdigest()[:16]
        mat_evbusu_versio_ratio = round(len(mat_evbusu_versio_breaches) / float(len(mat_evbusu_versio_obs)), 4) if mat_evbusu_versio_obs else 0.0
        return {
            "entity": "VersionTag",
            "total": len(mat_evbusu_versio_obs),
            "breaches": len(mat_evbusu_versio_breaches),
            "breach_ratio": mat_evbusu_versio_ratio,
            "digest": mat_evbusu_versio_digest,
        }

    def filter_version_tag_above_evbusu(self, min_checksum_ops: float = 27.5) -> List[MaterialsEventBusSubscriberVersionTagRecord]:
        """Return VersionTag records in event_bus_subscriber where checksum_ops_evbusu >= threshold."""
        return [r for r in self._mat_evbusu_versio_registry.values() if r.checksum_ops_evbusu >= min_checksum_ops]

    def export_version_tag_snapshot_evbusu(self) -> str:
        """Serialize VersionTag event_bus_subscriber registry state as JSON snapshot."""
        mat_evbusu_versio_rows = [
            {
                "id": r.version_tag_id,
                "stage": r.materials_evbusu_stage,
                "checksum_ops": r.checksum_ops_evbusu,
                "score": r.compute_version_tag_score_evbusu(),
            }
            for r in self._mat_evbusu_versio_registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "event_bus_subscriber", "entity": "VersionTag", "rows": mat_evbusu_versio_rows}, indent=2)
