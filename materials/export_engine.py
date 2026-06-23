"""Enterprise LMS Materials: Multi-Format Export Engine.

Domain Code: MAT | Module: materials.export_engine
Implements CSV, JSONL, XML, and tabular payload serialization streams for StudyPacket, AssetChecksum, and SnippetBundle.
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

MAT_EXPORT_ENGINE_VERSION = "2.6.4"
MAT_EXPORT_ENGINE_SEED = 324
MAT_EXPORT_ENGINE_STATES = ('UPLOADED', 'INDEXED', 'SHARED', 'DEPRECATED')
MAT_EXPORT_ENGINE_METRICS = ('byte_size', 'checksum_ops', 'download_rate', 'version_num')


@dataclass
class MaterialsExportEngineDescriptor:
    """Typed descriptor for Materials StudyPacket (MAT)."""
    materials_uid: str = field(default_factory=lambda: f"MAT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "StudyPacket"
    lifecycle_state: str = "UPLOADED"
    byte_size: float = 0.49
    checksum_ops: float = 2.2
    download_rate: float = 64.0
    version_num: float = 0.6
    labels: List[str] = field(default_factory=lambda: ["materials", "mat", "export_engine"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_mat(self) -> str:
        """Generate deterministic SHA-256 signature for StudyPacket."""
        raw_str = f"{self.materials_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.byte_size:.4f}|mat_export_engine_324"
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

class MaterialsExportEngineService:
    """Specialized Multi-Format Export Engine controller for Materials (MAT)."""

    def __init__(self, capacity: int = 424):
        self.capacity = capacity
        self._materials_export_engine_items: Dict[str, MaterialsExportEngineDescriptor] = {}
        self._materials_export_engine_events: List[str] = []

    def register_study_packet_mat(self, item: MaterialsExportEngineDescriptor) -> MaterialsExportEngineDescriptor:
        """Register StudyPacket descriptor inside Materials export_engine."""
        uid = item.materials_uid
        self._materials_export_engine_items[uid] = item
        self._materials_export_engine_events.append(f"MAT:EXPORT_ENGINE:REG:{uid}")
        return item

    def summarize_asset_checksum_mat(self) -> Dict[str, Any]:
        """Summarize byte_size and checksum_ops across registered AssetChecksum records."""
        items = list(self._materials_export_engine_items.values())
        if not items:
            return {"domain": "materials", "archetype": "export_engine", "count": 0, "byte_size_avg": 0.0}
        avg_m0 = sum(getattr(it, "byte_size", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "checksum_ops", 0.0) for it in items) / len(items)
        return {
            "domain": "materials",
            "archetype": "export_engine",
            "count": len(items),
            "byte_size_avg": round(avg_m0, 4),
            "checksum_ops_avg": round(avg_m1, 4),
        }

@dataclass
class MaterialsExportEngineStudyPacketRecord:
    """Multi-Format Export Engine record for StudyPacket in Materials (MAT)."""
    study_packet_id: str
    materials_exen_stage: str = "UPLOADED"
    byte_size_exen: float = 28.2
    mat_exen_study__tags: List[str] = field(default_factory=lambda: ["MAT", "exen", "study_packet"])
    mat_exen_study__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_study_packet_score_exen(self, weight: float = 1.69) -> float:
        """Evaluate exen weighted byte_size score for StudyPacket."""
        mat_exen_study__raw = (self.byte_size_exen * weight) + 3.2
        mat_exen_study__clamped = max(25.0, min(74.0, mat_exen_study__raw))
        return round(mat_exen_study__clamped, 4)

    def validate_study_packet_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify StudyPacket export_engine invariants and byte_size bounds [25.0, 74.0]."""
        mat_exen_study__issues: List[str] = []
        if not self.study_packet_id:
            mat_exen_study__issues.append("MAT-exen-01: missing study_packet_id")
        if self.byte_size_exen < 25.0 or self.byte_size_exen > 74.0:
            mat_exen_study__issues.append(f"MAT-exen-01: byte_size={self.byte_size_exen} outside [25.0, 74.0]")
        if self.materials_exen_stage not in MAT_EXPORT_ENGINE_STATES:
            mat_exen_study__issues.append(f"MAT-exen-01: invalid stage {self.materials_exen_stage}")
        return len(mat_exen_study__issues) == 0, mat_exen_study__issues


class MaterialsExportEngineStudyPacketProcessor:
    """Multi-Format Export Engine processor for StudyPacket within Materials (MAT)."""

    MAT_STUDY_PACKET_LIMIT = 74
    MAT_STUDY_PACKET_FACTOR = 1.69

    def __init__(self):
        self._mat_exen_study__registry: Dict[str, MaterialsExportEngineStudyPacketRecord] = {}
        self._mat_exen_study__audit: List[str] = []

    def upsert_study_packet_exen(self, rec_id: str, value: float, stage: str = "UPLOADED") -> MaterialsExportEngineStudyPacketRecord:
        """Create or update StudyPacket record with byte_size in export_engine."""
        mat_exen_study__rec = MaterialsExportEngineStudyPacketRecord(
            study_packet_id=rec_id,
            materials_exen_stage=stage,
            byte_size_exen=float(value),
        )
        self._mat_exen_study__registry[rec_id] = mat_exen_study__rec
        self._mat_exen_study__audit.append(f"MAT:exen:StudyPacket:{rec_id}={value:.2f}")
        return mat_exen_study__rec

    def audit_study_packet_drift(self, mat_exen_study__obs: List[float]) -> Dict[str, Any]:
        """Evaluate StudyPacket threshold drift and integrity digest."""
        mat_exen_study__breaches = [x for x in mat_exen_study__obs if x < 25.0 or x > 74.0]
        mat_exen_study__digest_src = f"MAT:exen:StudyPacket:{len(mat_exen_study__obs)}:{len(mat_exen_study__breaches)}"
        mat_exen_study__digest = hashlib.sha256(mat_exen_study__digest_src.encode("utf-8")).hexdigest()[:16]
        mat_exen_study__ratio = round(len(mat_exen_study__breaches) / float(len(mat_exen_study__obs)), 4) if mat_exen_study__obs else 0.0
        return {
            "entity": "StudyPacket",
            "total": len(mat_exen_study__obs),
            "breaches": len(mat_exen_study__breaches),
            "breach_ratio": mat_exen_study__ratio,
            "digest": mat_exen_study__digest,
        }

    def filter_study_packet_above_exen(self, min_byte_size: float = 25.0) -> List[MaterialsExportEngineStudyPacketRecord]:
        """Return StudyPacket records in export_engine where byte_size_exen >= threshold."""
        return [r for r in self._mat_exen_study__registry.values() if r.byte_size_exen >= min_byte_size]

    def export_study_packet_snapshot_exen(self) -> str:
        """Serialize StudyPacket export_engine registry state as JSON snapshot."""
        mat_exen_study__rows = [
            {
                "id": r.study_packet_id,
                "stage": r.materials_exen_stage,
                "byte_size": r.byte_size_exen,
                "score": r.compute_study_packet_score_exen(),
            }
            for r in self._mat_exen_study__registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "export_engine", "entity": "StudyPacket", "rows": mat_exen_study__rows}, indent=2)

@dataclass
class MaterialsExportEngineAssetChecksumRecord:
    """Multi-Format Export Engine record for AssetChecksum in Materials (MAT)."""
    asset_checksum_id: str
    materials_exen_stage: str = "INDEXED"
    checksum_ops_exen: float = 13.7
    mat_exen_asset__tags: List[str] = field(default_factory=lambda: ["MAT", "exen", "asset_checksum"])
    mat_exen_asset__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_asset_checksum_score_exen(self, weight: float = 1.01) -> float:
        """Evaluate exen weighted checksum_ops score for AssetChecksum."""
        mat_exen_asset__raw = (self.checksum_ops_exen * weight) + 2.7
        mat_exen_asset__clamped = max(11.0, min(103.0, mat_exen_asset__raw))
        return round(mat_exen_asset__clamped, 4)

    def validate_asset_checksum_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify AssetChecksum export_engine invariants and checksum_ops bounds [11.0, 103.0]."""
        mat_exen_asset__issues: List[str] = []
        if not self.asset_checksum_id:
            mat_exen_asset__issues.append("MAT-exen-02: missing asset_checksum_id")
        if self.checksum_ops_exen < 11.0 or self.checksum_ops_exen > 103.0:
            mat_exen_asset__issues.append(f"MAT-exen-02: checksum_ops={self.checksum_ops_exen} outside [11.0, 103.0]")
        if self.materials_exen_stage not in MAT_EXPORT_ENGINE_STATES:
            mat_exen_asset__issues.append(f"MAT-exen-02: invalid stage {self.materials_exen_stage}")
        return len(mat_exen_asset__issues) == 0, mat_exen_asset__issues


class MaterialsExportEngineAssetChecksumProcessor:
    """Multi-Format Export Engine processor for AssetChecksum within Materials (MAT)."""

    MAT_ASSET_CHECKSUM_LIMIT = 103
    MAT_ASSET_CHECKSUM_FACTOR = 1.01

    def __init__(self):
        self._mat_exen_asset__registry: Dict[str, MaterialsExportEngineAssetChecksumRecord] = {}
        self._mat_exen_asset__audit: List[str] = []

    def upsert_asset_checksum_exen(self, rec_id: str, value: float, stage: str = "INDEXED") -> MaterialsExportEngineAssetChecksumRecord:
        """Create or update AssetChecksum record with checksum_ops in export_engine."""
        mat_exen_asset__rec = MaterialsExportEngineAssetChecksumRecord(
            asset_checksum_id=rec_id,
            materials_exen_stage=stage,
            checksum_ops_exen=float(value),
        )
        self._mat_exen_asset__registry[rec_id] = mat_exen_asset__rec
        self._mat_exen_asset__audit.append(f"MAT:exen:AssetChecksum:{rec_id}={value:.2f}")
        return mat_exen_asset__rec

    def entropy_asset_checksum_buckets(self, mat_exen_asset__points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for AssetChecksum."""
        if not mat_exen_asset__points:
            return {"entity": "AssetChecksum", "mode": "entropy_exen", "entropy": 0.0, "bins": bins}
        mat_exen_asset__lo, mat_exen_asset__hi = min(mat_exen_asset__points), max(mat_exen_asset__points)
        mat_exen_asset__span = (mat_exen_asset__hi - mat_exen_asset__lo) or 1.0
        mat_exen_asset__hist = [0] * bins
        for mat_exen_asset__p in mat_exen_asset__points:
            mat_exen_asset__bi = min(bins - 1, int(((mat_exen_asset__p - mat_exen_asset__lo) / mat_exen_asset__span) * bins))
            mat_exen_asset__hist[mat_exen_asset__bi] += 1
        mat_exen_asset__tot = float(len(mat_exen_asset__points))
        mat_exen_asset__ent = -sum((c / mat_exen_asset__tot) * math.log2(c / mat_exen_asset__tot) for c in mat_exen_asset__hist if c > 0)
        return {
            "entity": "AssetChecksum",
            "bins": mat_exen_asset__hist,
            "entropy": round(mat_exen_asset__ent, 4),
        }

    def filter_asset_checksum_above_exen(self, min_checksum_ops: float = 14.5) -> List[MaterialsExportEngineAssetChecksumRecord]:
        """Return AssetChecksum records in export_engine where checksum_ops_exen >= threshold."""
        return [r for r in self._mat_exen_asset__registry.values() if r.checksum_ops_exen >= min_checksum_ops]

    def export_asset_checksum_snapshot_exen(self) -> str:
        """Serialize AssetChecksum export_engine registry state as JSON snapshot."""
        mat_exen_asset__rows = [
            {
                "id": r.asset_checksum_id,
                "stage": r.materials_exen_stage,
                "checksum_ops": r.checksum_ops_exen,
                "score": r.compute_asset_checksum_score_exen(),
            }
            for r in self._mat_exen_asset__registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "export_engine", "entity": "AssetChecksum", "rows": mat_exen_asset__rows}, indent=2)

@dataclass
class MaterialsExportEngineSnippetBundleRecord:
    """Multi-Format Export Engine record for SnippetBundle in Materials (MAT)."""
    snippet_bundle_id: str
    materials_exen_stage: str = "SHARED"
    download_rate_exen: float = 24.2
    mat_exen_snippe_tags: List[str] = field(default_factory=lambda: ["MAT", "exen", "snippet_bundle"])
    mat_exen_snippe_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_snippet_bundle_score_exen(self, weight: float = 1.18) -> float:
        """Evaluate exen weighted download_rate score for SnippetBundle."""
        mat_exen_snippe_raw = (self.download_rate_exen * weight) + 2.2
        mat_exen_snippe_clamped = max(22.0, min(132.0, mat_exen_snippe_raw))
        return round(mat_exen_snippe_clamped, 4)

    def validate_snippet_bundle_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify SnippetBundle export_engine invariants and download_rate bounds [22.0, 132.0]."""
        mat_exen_snippe_issues: List[str] = []
        if not self.snippet_bundle_id:
            mat_exen_snippe_issues.append("MAT-exen-03: missing snippet_bundle_id")
        if self.download_rate_exen < 22.0 or self.download_rate_exen > 132.0:
            mat_exen_snippe_issues.append(f"MAT-exen-03: download_rate={self.download_rate_exen} outside [22.0, 132.0]")
        if self.materials_exen_stage not in MAT_EXPORT_ENGINE_STATES:
            mat_exen_snippe_issues.append(f"MAT-exen-03: invalid stage {self.materials_exen_stage}")
        return len(mat_exen_snippe_issues) == 0, mat_exen_snippe_issues


class MaterialsExportEngineSnippetBundleProcessor:
    """Multi-Format Export Engine processor for SnippetBundle within Materials (MAT)."""

    MAT_SNIPPET_BUNDLE_LIMIT = 132
    MAT_SNIPPET_BUNDLE_FACTOR = 1.18

    def __init__(self):
        self._mat_exen_snippe_registry: Dict[str, MaterialsExportEngineSnippetBundleRecord] = {}
        self._mat_exen_snippe_audit: List[str] = []

    def upsert_snippet_bundle_exen(self, rec_id: str, value: float, stage: str = "SHARED") -> MaterialsExportEngineSnippetBundleRecord:
        """Create or update SnippetBundle record with download_rate in export_engine."""
        mat_exen_snippe_rec = MaterialsExportEngineSnippetBundleRecord(
            snippet_bundle_id=rec_id,
            materials_exen_stage=stage,
            download_rate_exen=float(value),
        )
        self._mat_exen_snippe_registry[rec_id] = mat_exen_snippe_rec
        self._mat_exen_snippe_audit.append(f"MAT:exen:SnippetBundle:{rec_id}={value:.2f}")
        return mat_exen_snippe_rec

    def evaluate_snippet_bundle_cohort(self, mat_exen_snippe_samples: List[float]) -> Dict[str, Any]:
        """Compute SnippetBundle cohort dispersion and z-score outlier count."""
        if not mat_exen_snippe_samples:
            return {"entity": "SnippetBundle", "mode": "zscore_exen", "count": 0, "mean": 0.0, "outliers": 0}
        mat_exen_snippe_scaled = [round((v * self.MAT_SNIPPET_BUNDLE_FACTOR) + 2.2, 4) for v in mat_exen_snippe_samples]
        mat_exen_snippe_n = len(mat_exen_snippe_scaled)
        mat_exen_snippe_mean = sum(mat_exen_snippe_scaled) / float(mat_exen_snippe_n)
        mat_exen_snippe_var = sum((x - mat_exen_snippe_mean) ** 2 for x in mat_exen_snippe_scaled) / float(mat_exen_snippe_n)
        mat_exen_snippe_std = math.sqrt(mat_exen_snippe_var) or 1e-6
        mat_exen_snippe_outliers = sum(1 for x in mat_exen_snippe_scaled if abs(x - mat_exen_snippe_mean) > 2.0 * mat_exen_snippe_std)
        return {
            "entity": "SnippetBundle",
            "metric": "download_rate",
            "count": mat_exen_snippe_n,
            "mean": round(mat_exen_snippe_mean, 4),
            "std_dev": round(mat_exen_snippe_std, 4),
            "outliers": mat_exen_snippe_outliers,
        }

    def filter_snippet_bundle_above_exen(self, min_download_rate: float = 29.0) -> List[MaterialsExportEngineSnippetBundleRecord]:
        """Return SnippetBundle records in export_engine where download_rate_exen >= threshold."""
        return [r for r in self._mat_exen_snippe_registry.values() if r.download_rate_exen >= min_download_rate]

    def export_snippet_bundle_snapshot_exen(self) -> str:
        """Serialize SnippetBundle export_engine registry state as JSON snapshot."""
        mat_exen_snippe_rows = [
            {
                "id": r.snippet_bundle_id,
                "stage": r.materials_exen_stage,
                "download_rate": r.download_rate_exen,
                "score": r.compute_snippet_bundle_score_exen(),
            }
            for r in self._mat_exen_snippe_registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "export_engine", "entity": "SnippetBundle", "rows": mat_exen_snippe_rows}, indent=2)

@dataclass
class MaterialsExportEngineSlideDeckRecord:
    """Multi-Format Export Engine record for SlideDeck in Materials (MAT)."""
    slide_deck_id: str
    materials_exen_stage: str = "DEPRECATED"
    version_num_exen: float = 9.7
    mat_exen_slide__tags: List[str] = field(default_factory=lambda: ["MAT", "exen", "slide_deck"])
    mat_exen_slide__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_slide_deck_score_exen(self, weight: float = 1.35) -> float:
        """Evaluate exen weighted version_num score for SlideDeck."""
        mat_exen_slide__raw = (self.version_num_exen * weight) + 1.7
        mat_exen_slide__clamped = max(8.0, min(161.0, mat_exen_slide__raw))
        return round(mat_exen_slide__clamped, 4)

    def validate_slide_deck_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify SlideDeck export_engine invariants and version_num bounds [8.0, 161.0]."""
        mat_exen_slide__issues: List[str] = []
        if not self.slide_deck_id:
            mat_exen_slide__issues.append("MAT-exen-04: missing slide_deck_id")
        if self.version_num_exen < 8.0 or self.version_num_exen > 161.0:
            mat_exen_slide__issues.append(f"MAT-exen-04: version_num={self.version_num_exen} outside [8.0, 161.0]")
        if self.materials_exen_stage not in MAT_EXPORT_ENGINE_STATES:
            mat_exen_slide__issues.append(f"MAT-exen-04: invalid stage {self.materials_exen_stage}")
        return len(mat_exen_slide__issues) == 0, mat_exen_slide__issues


class MaterialsExportEngineSlideDeckProcessor:
    """Multi-Format Export Engine processor for SlideDeck within Materials (MAT)."""

    MAT_SLIDE_DECK_LIMIT = 161
    MAT_SLIDE_DECK_FACTOR = 1.35

    def __init__(self):
        self._mat_exen_slide__registry: Dict[str, MaterialsExportEngineSlideDeckRecord] = {}
        self._mat_exen_slide__audit: List[str] = []

    def upsert_slide_deck_exen(self, rec_id: str, value: float, stage: str = "DEPRECATED") -> MaterialsExportEngineSlideDeckRecord:
        """Create or update SlideDeck record with version_num in export_engine."""
        mat_exen_slide__rec = MaterialsExportEngineSlideDeckRecord(
            slide_deck_id=rec_id,
            materials_exen_stage=stage,
            version_num_exen=float(value),
        )
        self._mat_exen_slide__registry[rec_id] = mat_exen_slide__rec
        self._mat_exen_slide__audit.append(f"MAT:exen:SlideDeck:{rec_id}={value:.2f}")
        return mat_exen_slide__rec

    def smooth_slide_deck_series(self, mat_exen_slide__series: List[float], alpha: float = 0.42) -> Dict[str, Any]:
        """Apply exponential smoothing over SlideDeck version_num time series."""
        if not mat_exen_slide__series:
            return {"entity": "SlideDeck", "mode": "ema_exen", "ema": 0.0, "slope": 0.0}
        mat_exen_slide__ema = mat_exen_slide__series[0] * self.MAT_SLIDE_DECK_FACTOR
        mat_exen_slide__prev = mat_exen_slide__ema
        for mat_exen_slide__pt in mat_exen_slide__series[1:]:
            mat_exen_slide__prev = mat_exen_slide__ema
            mat_exen_slide__adj = (mat_exen_slide__pt * self.MAT_SLIDE_DECK_FACTOR) + 1.7
            mat_exen_slide__ema = (alpha * mat_exen_slide__adj) + ((1.0 - alpha) * mat_exen_slide__ema)
        return {
            "entity": "SlideDeck",
            "metric": "version_num",
            "ema": round(mat_exen_slide__ema, 4),
            "slope": round(mat_exen_slide__ema - mat_exen_slide__prev, 4),
        }

    def filter_slide_deck_above_exen(self, min_version_num: float = 18.5) -> List[MaterialsExportEngineSlideDeckRecord]:
        """Return SlideDeck records in export_engine where version_num_exen >= threshold."""
        return [r for r in self._mat_exen_slide__registry.values() if r.version_num_exen >= min_version_num]

    def export_slide_deck_snapshot_exen(self) -> str:
        """Serialize SlideDeck export_engine registry state as JSON snapshot."""
        mat_exen_slide__rows = [
            {
                "id": r.slide_deck_id,
                "stage": r.materials_exen_stage,
                "version_num": r.version_num_exen,
                "score": r.compute_slide_deck_score_exen(),
            }
            for r in self._mat_exen_slide__registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "export_engine", "entity": "SlideDeck", "rows": mat_exen_slide__rows}, indent=2)

@dataclass
class MaterialsExportEngineDownloadQuotaRecord:
    """Multi-Format Export Engine record for DownloadQuota in Materials (MAT)."""
    download_quota_id: str
    materials_exen_stage: str = "UPLOADED"
    byte_size_exen: float = 20.2
    mat_exen_downlo_tags: List[str] = field(default_factory=lambda: ["MAT", "exen", "download_quota"])
    mat_exen_downlo_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_download_quota_score_exen(self, weight: float = 1.52) -> float:
        """Evaluate exen weighted byte_size score for DownloadQuota."""
        mat_exen_downlo_raw = (self.byte_size_exen * weight) + 1.2
        mat_exen_downlo_clamped = max(19.0, min(190.0, mat_exen_downlo_raw))
        return round(mat_exen_downlo_clamped, 4)

    def validate_download_quota_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify DownloadQuota export_engine invariants and byte_size bounds [19.0, 190.0]."""
        mat_exen_downlo_issues: List[str] = []
        if not self.download_quota_id:
            mat_exen_downlo_issues.append("MAT-exen-05: missing download_quota_id")
        if self.byte_size_exen < 19.0 or self.byte_size_exen > 190.0:
            mat_exen_downlo_issues.append(f"MAT-exen-05: byte_size={self.byte_size_exen} outside [19.0, 190.0]")
        if self.materials_exen_stage not in MAT_EXPORT_ENGINE_STATES:
            mat_exen_downlo_issues.append(f"MAT-exen-05: invalid stage {self.materials_exen_stage}")
        return len(mat_exen_downlo_issues) == 0, mat_exen_downlo_issues


class MaterialsExportEngineDownloadQuotaProcessor:
    """Multi-Format Export Engine processor for DownloadQuota within Materials (MAT)."""

    MAT_DOWNLOAD_QUOTA_LIMIT = 190
    MAT_DOWNLOAD_QUOTA_FACTOR = 1.52

    def __init__(self):
        self._mat_exen_downlo_registry: Dict[str, MaterialsExportEngineDownloadQuotaRecord] = {}
        self._mat_exen_downlo_audit: List[str] = []

    def upsert_download_quota_exen(self, rec_id: str, value: float, stage: str = "UPLOADED") -> MaterialsExportEngineDownloadQuotaRecord:
        """Create or update DownloadQuota record with byte_size in export_engine."""
        mat_exen_downlo_rec = MaterialsExportEngineDownloadQuotaRecord(
            download_quota_id=rec_id,
            materials_exen_stage=stage,
            byte_size_exen=float(value),
        )
        self._mat_exen_downlo_registry[rec_id] = mat_exen_downlo_rec
        self._mat_exen_downlo_audit.append(f"MAT:exen:DownloadQuota:{rec_id}={value:.2f}")
        return mat_exen_downlo_rec

    def quantiles_download_quota_band(self, mat_exen_downlo_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for DownloadQuota byte_size."""
        if not mat_exen_downlo_values:
            return {"entity": "DownloadQuota", "mode": "quantile_exen", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        mat_exen_downlo_sorted = sorted(round(v * self.MAT_DOWNLOAD_QUOTA_FACTOR + 1.2, 4) for v in mat_exen_downlo_values)
        mat_exen_downlo_k = len(mat_exen_downlo_sorted) - 1
        mat_exen_downlo_p25 = mat_exen_downlo_sorted[int(0.25 * mat_exen_downlo_k)]
        mat_exen_downlo_p50 = mat_exen_downlo_sorted[int(0.50 * mat_exen_downlo_k)]
        mat_exen_downlo_p90 = mat_exen_downlo_sorted[int(0.90 * mat_exen_downlo_k)]
        return {
            "entity": "DownloadQuota",
            "metric": "byte_size",
            "p25": mat_exen_downlo_p25,
            "p50": mat_exen_downlo_p50,
            "p90": mat_exen_downlo_p90,
        }

    def filter_download_quota_above_exen(self, min_byte_size: float = 33.0) -> List[MaterialsExportEngineDownloadQuotaRecord]:
        """Return DownloadQuota records in export_engine where byte_size_exen >= threshold."""
        return [r for r in self._mat_exen_downlo_registry.values() if r.byte_size_exen >= min_byte_size]

    def export_download_quota_snapshot_exen(self) -> str:
        """Serialize DownloadQuota export_engine registry state as JSON snapshot."""
        mat_exen_downlo_rows = [
            {
                "id": r.download_quota_id,
                "stage": r.materials_exen_stage,
                "byte_size": r.byte_size_exen,
                "score": r.compute_download_quota_score_exen(),
            }
            for r in self._mat_exen_downlo_registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "export_engine", "entity": "DownloadQuota", "rows": mat_exen_downlo_rows}, indent=2)

@dataclass
class MaterialsExportEngineVersionTagRecord:
    """Multi-Format Export Engine record for VersionTag in Materials (MAT)."""
    version_tag_id: str
    materials_exen_stage: str = "INDEXED"
    checksum_ops_exen: float = 5.7
    mat_exen_versio_tags: List[str] = field(default_factory=lambda: ["MAT", "exen", "version_tag"])
    mat_exen_versio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_version_tag_score_exen(self, weight: float = 1.69) -> float:
        """Evaluate exen weighted checksum_ops score for VersionTag."""
        mat_exen_versio_raw = (self.checksum_ops_exen * weight) + 0.7
        mat_exen_versio_clamped = max(5.0, min(69.0, mat_exen_versio_raw))
        return round(mat_exen_versio_clamped, 4)

    def validate_version_tag_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify VersionTag export_engine invariants and checksum_ops bounds [5.0, 69.0]."""
        mat_exen_versio_issues: List[str] = []
        if not self.version_tag_id:
            mat_exen_versio_issues.append("MAT-exen-06: missing version_tag_id")
        if self.checksum_ops_exen < 5.0 or self.checksum_ops_exen > 69.0:
            mat_exen_versio_issues.append(f"MAT-exen-06: checksum_ops={self.checksum_ops_exen} outside [5.0, 69.0]")
        if self.materials_exen_stage not in MAT_EXPORT_ENGINE_STATES:
            mat_exen_versio_issues.append(f"MAT-exen-06: invalid stage {self.materials_exen_stage}")
        return len(mat_exen_versio_issues) == 0, mat_exen_versio_issues


class MaterialsExportEngineVersionTagProcessor:
    """Multi-Format Export Engine processor for VersionTag within Materials (MAT)."""

    MAT_VERSION_TAG_LIMIT = 69
    MAT_VERSION_TAG_FACTOR = 1.69

    def __init__(self):
        self._mat_exen_versio_registry: Dict[str, MaterialsExportEngineVersionTagRecord] = {}
        self._mat_exen_versio_audit: List[str] = []

    def upsert_version_tag_exen(self, rec_id: str, value: float, stage: str = "INDEXED") -> MaterialsExportEngineVersionTagRecord:
        """Create or update VersionTag record with checksum_ops in export_engine."""
        mat_exen_versio_rec = MaterialsExportEngineVersionTagRecord(
            version_tag_id=rec_id,
            materials_exen_stage=stage,
            checksum_ops_exen=float(value),
        )
        self._mat_exen_versio_registry[rec_id] = mat_exen_versio_rec
        self._mat_exen_versio_audit.append(f"MAT:exen:VersionTag:{rec_id}={value:.2f}")
        return mat_exen_versio_rec

    def audit_version_tag_drift(self, mat_exen_versio_obs: List[float]) -> Dict[str, Any]:
        """Evaluate VersionTag threshold drift and integrity digest."""
        mat_exen_versio_breaches = [x for x in mat_exen_versio_obs if x < 5.0 or x > 69.0]
        mat_exen_versio_digest_src = f"MAT:exen:VersionTag:{len(mat_exen_versio_obs)}:{len(mat_exen_versio_breaches)}"
        mat_exen_versio_digest = hashlib.sha256(mat_exen_versio_digest_src.encode("utf-8")).hexdigest()[:16]
        mat_exen_versio_ratio = round(len(mat_exen_versio_breaches) / float(len(mat_exen_versio_obs)), 4) if mat_exen_versio_obs else 0.0
        return {
            "entity": "VersionTag",
            "total": len(mat_exen_versio_obs),
            "breaches": len(mat_exen_versio_breaches),
            "breach_ratio": mat_exen_versio_ratio,
            "digest": mat_exen_versio_digest,
        }

    def filter_version_tag_above_exen(self, min_checksum_ops: float = 22.5) -> List[MaterialsExportEngineVersionTagRecord]:
        """Return VersionTag records in export_engine where checksum_ops_exen >= threshold."""
        return [r for r in self._mat_exen_versio_registry.values() if r.checksum_ops_exen >= min_checksum_ops]

    def export_version_tag_snapshot_exen(self) -> str:
        """Serialize VersionTag export_engine registry state as JSON snapshot."""
        mat_exen_versio_rows = [
            {
                "id": r.version_tag_id,
                "stage": r.materials_exen_stage,
                "checksum_ops": r.checksum_ops_exen,
                "score": r.compute_version_tag_score_exen(),
            }
            for r in self._mat_exen_versio_registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "export_engine", "entity": "VersionTag", "rows": mat_exen_versio_rows}, indent=2)
