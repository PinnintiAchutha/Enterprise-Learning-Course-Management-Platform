"""Enterprise LMS Materials: Entity Schema & Type Annotations.

Domain Code: MAT | Module: materials.schema_definitions
Implements dataclass schemas, field constraints, and typed JSON serialization for StudyPacket, AssetChecksum, and SnippetBundle.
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

MAT_SCHEMA_DEFINITIONS_VERSION = "2.6.3"
MAT_SCHEMA_DEFINITIONS_SEED = 233
MAT_SCHEMA_DEFINITIONS_STATES = ('UPLOADED', 'INDEXED', 'SHARED', 'DEPRECATED')
MAT_SCHEMA_DEFINITIONS_METRICS = ('byte_size', 'checksum_ops', 'download_rate', 'version_num')


@dataclass
class MaterialsSchemaDefinitionsDescriptor:
    """Typed descriptor for Materials StudyPacket (MAT)."""
    materials_uid: str = field(default_factory=lambda: f"MAT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "StudyPacket"
    lifecycle_state: str = "UPLOADED"
    byte_size: float = 0.58
    checksum_ops: float = 2.15
    download_rate: float = 63.0
    version_num: float = 1.7
    labels: List[str] = field(default_factory=lambda: ["materials", "mat", "schema_definitions"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_mat(self) -> str:
        """Generate deterministic SHA-256 signature for StudyPacket."""
        raw_str = f"{self.materials_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.byte_size:.4f}|mat_schema_definitions_233"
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

class MaterialsSchemaDefinitionsService:
    """Specialized Entity Schema & Type Annotations controller for Materials (MAT)."""

    def __init__(self, capacity: int = 333):
        self.capacity = capacity
        self._materials_schema_definitions_items: Dict[str, MaterialsSchemaDefinitionsDescriptor] = {}
        self._materials_schema_definitions_events: List[str] = []

    def register_study_packet_mat(self, item: MaterialsSchemaDefinitionsDescriptor) -> MaterialsSchemaDefinitionsDescriptor:
        """Register StudyPacket descriptor inside Materials schema_definitions."""
        uid = item.materials_uid
        self._materials_schema_definitions_items[uid] = item
        self._materials_schema_definitions_events.append(f"MAT:SCHEMA_DEFINITIONS:REG:{uid}")
        return item

    def summarize_asset_checksum_mat(self) -> Dict[str, Any]:
        """Summarize byte_size and checksum_ops across registered AssetChecksum records."""
        items = list(self._materials_schema_definitions_items.values())
        if not items:
            return {"domain": "materials", "archetype": "schema_definitions", "count": 0, "byte_size_avg": 0.0}
        avg_m0 = sum(getattr(it, "byte_size", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "checksum_ops", 0.0) for it in items) / len(items)
        return {
            "domain": "materials",
            "archetype": "schema_definitions",
            "count": len(items),
            "byte_size_avg": round(avg_m0, 4),
            "checksum_ops_avg": round(avg_m1, 4),
        }

@dataclass
class MaterialsSchemaDefinitionsStudyPacketRecord:
    """Entity Schema & Type Annotations record for StudyPacket in Materials (MAT)."""
    study_packet_id: str
    materials_scde_stage: str = "UPLOADED"
    byte_size_scde: float = 13.1
    mat_scde_study__tags: List[str] = field(default_factory=lambda: ["MAT", "scde", "study_packet"])
    mat_scde_study__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_study_packet_score_scde(self, weight: float = 1.63) -> float:
        """Evaluate scde weighted byte_size score for StudyPacket."""
        mat_scde_study__raw = (self.byte_size_scde * weight) + 4.1
        mat_scde_study__clamped = max(9.0, min(133.0, mat_scde_study__raw))
        return round(mat_scde_study__clamped, 4)

    def validate_study_packet_bounds_scde(self) -> Tuple[bool, List[str]]:
        """Verify StudyPacket schema_definitions invariants and byte_size bounds [9.0, 133.0]."""
        mat_scde_study__issues: List[str] = []
        if not self.study_packet_id:
            mat_scde_study__issues.append("MAT-scde-01: missing study_packet_id")
        if self.byte_size_scde < 9.0 or self.byte_size_scde > 133.0:
            mat_scde_study__issues.append(f"MAT-scde-01: byte_size={self.byte_size_scde} outside [9.0, 133.0]")
        if self.materials_scde_stage not in MAT_SCHEMA_DEFINITIONS_STATES:
            mat_scde_study__issues.append(f"MAT-scde-01: invalid stage {self.materials_scde_stage}")
        return len(mat_scde_study__issues) == 0, mat_scde_study__issues


class MaterialsSchemaDefinitionsStudyPacketProcessor:
    """Entity Schema & Type Annotations processor for StudyPacket within Materials (MAT)."""

    MAT_STUDY_PACKET_LIMIT = 133
    MAT_STUDY_PACKET_FACTOR = 1.63

    def __init__(self):
        self._mat_scde_study__registry: Dict[str, MaterialsSchemaDefinitionsStudyPacketRecord] = {}
        self._mat_scde_study__audit: List[str] = []

    def upsert_study_packet_scde(self, rec_id: str, value: float, stage: str = "UPLOADED") -> MaterialsSchemaDefinitionsStudyPacketRecord:
        """Create or update StudyPacket record with byte_size in schema_definitions."""
        mat_scde_study__rec = MaterialsSchemaDefinitionsStudyPacketRecord(
            study_packet_id=rec_id,
            materials_scde_stage=stage,
            byte_size_scde=float(value),
        )
        self._mat_scde_study__registry[rec_id] = mat_scde_study__rec
        self._mat_scde_study__audit.append(f"MAT:scde:StudyPacket:{rec_id}={value:.2f}")
        return mat_scde_study__rec

    def evaluate_study_packet_cohort(self, mat_scde_study__samples: List[float]) -> Dict[str, Any]:
        """Compute StudyPacket cohort dispersion and z-score outlier count."""
        if not mat_scde_study__samples:
            return {"entity": "StudyPacket", "mode": "zscore_scde", "count": 0, "mean": 0.0, "outliers": 0}
        mat_scde_study__scaled = [round((v * self.MAT_STUDY_PACKET_FACTOR) + 4.1, 4) for v in mat_scde_study__samples]
        mat_scde_study__n = len(mat_scde_study__scaled)
        mat_scde_study__mean = sum(mat_scde_study__scaled) / float(mat_scde_study__n)
        mat_scde_study__var = sum((x - mat_scde_study__mean) ** 2 for x in mat_scde_study__scaled) / float(mat_scde_study__n)
        mat_scde_study__std = math.sqrt(mat_scde_study__var) or 1e-6
        mat_scde_study__outliers = sum(1 for x in mat_scde_study__scaled if abs(x - mat_scde_study__mean) > 2.0 * mat_scde_study__std)
        return {
            "entity": "StudyPacket",
            "metric": "byte_size",
            "count": mat_scde_study__n,
            "mean": round(mat_scde_study__mean, 4),
            "std_dev": round(mat_scde_study__std, 4),
            "outliers": mat_scde_study__outliers,
        }

    def filter_study_packet_above_scde(self, min_byte_size: float = 9.0) -> List[MaterialsSchemaDefinitionsStudyPacketRecord]:
        """Return StudyPacket records in schema_definitions where byte_size_scde >= threshold."""
        return [r for r in self._mat_scde_study__registry.values() if r.byte_size_scde >= min_byte_size]

    def export_study_packet_snapshot_scde(self) -> str:
        """Serialize StudyPacket schema_definitions registry state as JSON snapshot."""
        mat_scde_study__rows = [
            {
                "id": r.study_packet_id,
                "stage": r.materials_scde_stage,
                "byte_size": r.byte_size_scde,
                "score": r.compute_study_packet_score_scde(),
            }
            for r in self._mat_scde_study__registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "schema_definitions", "entity": "StudyPacket", "rows": mat_scde_study__rows}, indent=2)

@dataclass
class MaterialsSchemaDefinitionsAssetChecksumRecord:
    """Entity Schema & Type Annotations record for AssetChecksum in Materials (MAT)."""
    asset_checksum_id: str
    materials_scde_stage: str = "INDEXED"
    checksum_ops_scde: float = 23.9
    mat_scde_asset__tags: List[str] = field(default_factory=lambda: ["MAT", "scde", "asset_checksum"])
    mat_scde_asset__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_asset_checksum_score_scde(self, weight: float = 1.8) -> float:
        """Evaluate scde weighted checksum_ops score for AssetChecksum."""
        mat_scde_asset__raw = (self.checksum_ops_scde * weight) + 3.9
        mat_scde_asset__clamped = max(20.0, min(162.0, mat_scde_asset__raw))
        return round(mat_scde_asset__clamped, 4)

    def validate_asset_checksum_bounds_scde(self) -> Tuple[bool, List[str]]:
        """Verify AssetChecksum schema_definitions invariants and checksum_ops bounds [20.0, 162.0]."""
        mat_scde_asset__issues: List[str] = []
        if not self.asset_checksum_id:
            mat_scde_asset__issues.append("MAT-scde-02: missing asset_checksum_id")
        if self.checksum_ops_scde < 20.0 or self.checksum_ops_scde > 162.0:
            mat_scde_asset__issues.append(f"MAT-scde-02: checksum_ops={self.checksum_ops_scde} outside [20.0, 162.0]")
        if self.materials_scde_stage not in MAT_SCHEMA_DEFINITIONS_STATES:
            mat_scde_asset__issues.append(f"MAT-scde-02: invalid stage {self.materials_scde_stage}")
        return len(mat_scde_asset__issues) == 0, mat_scde_asset__issues


class MaterialsSchemaDefinitionsAssetChecksumProcessor:
    """Entity Schema & Type Annotations processor for AssetChecksum within Materials (MAT)."""

    MAT_ASSET_CHECKSUM_LIMIT = 162
    MAT_ASSET_CHECKSUM_FACTOR = 1.8

    def __init__(self):
        self._mat_scde_asset__registry: Dict[str, MaterialsSchemaDefinitionsAssetChecksumRecord] = {}
        self._mat_scde_asset__audit: List[str] = []

    def upsert_asset_checksum_scde(self, rec_id: str, value: float, stage: str = "INDEXED") -> MaterialsSchemaDefinitionsAssetChecksumRecord:
        """Create or update AssetChecksum record with checksum_ops in schema_definitions."""
        mat_scde_asset__rec = MaterialsSchemaDefinitionsAssetChecksumRecord(
            asset_checksum_id=rec_id,
            materials_scde_stage=stage,
            checksum_ops_scde=float(value),
        )
        self._mat_scde_asset__registry[rec_id] = mat_scde_asset__rec
        self._mat_scde_asset__audit.append(f"MAT:scde:AssetChecksum:{rec_id}={value:.2f}")
        return mat_scde_asset__rec

    def smooth_asset_checksum_series(self, mat_scde_asset__series: List[float], alpha: float = 0.69) -> Dict[str, Any]:
        """Apply exponential smoothing over AssetChecksum checksum_ops time series."""
        if not mat_scde_asset__series:
            return {"entity": "AssetChecksum", "mode": "ema_scde", "ema": 0.0, "slope": 0.0}
        mat_scde_asset__ema = mat_scde_asset__series[0] * self.MAT_ASSET_CHECKSUM_FACTOR
        mat_scde_asset__prev = mat_scde_asset__ema
        for mat_scde_asset__pt in mat_scde_asset__series[1:]:
            mat_scde_asset__prev = mat_scde_asset__ema
            mat_scde_asset__adj = (mat_scde_asset__pt * self.MAT_ASSET_CHECKSUM_FACTOR) + 3.9
            mat_scde_asset__ema = (alpha * mat_scde_asset__adj) + ((1.0 - alpha) * mat_scde_asset__ema)
        return {
            "entity": "AssetChecksum",
            "metric": "checksum_ops",
            "ema": round(mat_scde_asset__ema, 4),
            "slope": round(mat_scde_asset__ema - mat_scde_asset__prev, 4),
        }

    def filter_asset_checksum_above_scde(self, min_checksum_ops: float = 23.5) -> List[MaterialsSchemaDefinitionsAssetChecksumRecord]:
        """Return AssetChecksum records in schema_definitions where checksum_ops_scde >= threshold."""
        return [r for r in self._mat_scde_asset__registry.values() if r.checksum_ops_scde >= min_checksum_ops]

    def export_asset_checksum_snapshot_scde(self) -> str:
        """Serialize AssetChecksum schema_definitions registry state as JSON snapshot."""
        mat_scde_asset__rows = [
            {
                "id": r.asset_checksum_id,
                "stage": r.materials_scde_stage,
                "checksum_ops": r.checksum_ops_scde,
                "score": r.compute_asset_checksum_score_scde(),
            }
            for r in self._mat_scde_asset__registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "schema_definitions", "entity": "AssetChecksum", "rows": mat_scde_asset__rows}, indent=2)

@dataclass
class MaterialsSchemaDefinitionsSnippetBundleRecord:
    """Entity Schema & Type Annotations record for SnippetBundle in Materials (MAT)."""
    snippet_bundle_id: str
    materials_scde_stage: str = "SHARED"
    download_rate_scde: float = 9.7
    mat_scde_snippe_tags: List[str] = field(default_factory=lambda: ["MAT", "scde", "snippet_bundle"])
    mat_scde_snippe_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_snippet_bundle_score_scde(self, weight: float = 1.12) -> float:
        """Evaluate scde weighted download_rate score for SnippetBundle."""
        mat_scde_snippe_raw = (self.download_rate_scde * weight) + 3.7
        mat_scde_snippe_clamped = max(6.0, min(191.0, mat_scde_snippe_raw))
        return round(mat_scde_snippe_clamped, 4)

    def validate_snippet_bundle_bounds_scde(self) -> Tuple[bool, List[str]]:
        """Verify SnippetBundle schema_definitions invariants and download_rate bounds [6.0, 191.0]."""
        mat_scde_snippe_issues: List[str] = []
        if not self.snippet_bundle_id:
            mat_scde_snippe_issues.append("MAT-scde-03: missing snippet_bundle_id")
        if self.download_rate_scde < 6.0 or self.download_rate_scde > 191.0:
            mat_scde_snippe_issues.append(f"MAT-scde-03: download_rate={self.download_rate_scde} outside [6.0, 191.0]")
        if self.materials_scde_stage not in MAT_SCHEMA_DEFINITIONS_STATES:
            mat_scde_snippe_issues.append(f"MAT-scde-03: invalid stage {self.materials_scde_stage}")
        return len(mat_scde_snippe_issues) == 0, mat_scde_snippe_issues


class MaterialsSchemaDefinitionsSnippetBundleProcessor:
    """Entity Schema & Type Annotations processor for SnippetBundle within Materials (MAT)."""

    MAT_SNIPPET_BUNDLE_LIMIT = 191
    MAT_SNIPPET_BUNDLE_FACTOR = 1.12

    def __init__(self):
        self._mat_scde_snippe_registry: Dict[str, MaterialsSchemaDefinitionsSnippetBundleRecord] = {}
        self._mat_scde_snippe_audit: List[str] = []

    def upsert_snippet_bundle_scde(self, rec_id: str, value: float, stage: str = "SHARED") -> MaterialsSchemaDefinitionsSnippetBundleRecord:
        """Create or update SnippetBundle record with download_rate in schema_definitions."""
        mat_scde_snippe_rec = MaterialsSchemaDefinitionsSnippetBundleRecord(
            snippet_bundle_id=rec_id,
            materials_scde_stage=stage,
            download_rate_scde=float(value),
        )
        self._mat_scde_snippe_registry[rec_id] = mat_scde_snippe_rec
        self._mat_scde_snippe_audit.append(f"MAT:scde:SnippetBundle:{rec_id}={value:.2f}")
        return mat_scde_snippe_rec

    def quantiles_snippet_bundle_band(self, mat_scde_snippe_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for SnippetBundle download_rate."""
        if not mat_scde_snippe_values:
            return {"entity": "SnippetBundle", "mode": "quantile_scde", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        mat_scde_snippe_sorted = sorted(round(v * self.MAT_SNIPPET_BUNDLE_FACTOR + 3.7, 4) for v in mat_scde_snippe_values)
        mat_scde_snippe_k = len(mat_scde_snippe_sorted) - 1
        mat_scde_snippe_p25 = mat_scde_snippe_sorted[int(0.25 * mat_scde_snippe_k)]
        mat_scde_snippe_p50 = mat_scde_snippe_sorted[int(0.50 * mat_scde_snippe_k)]
        mat_scde_snippe_p90 = mat_scde_snippe_sorted[int(0.90 * mat_scde_snippe_k)]
        return {
            "entity": "SnippetBundle",
            "metric": "download_rate",
            "p25": mat_scde_snippe_p25,
            "p50": mat_scde_snippe_p50,
            "p90": mat_scde_snippe_p90,
        }

    def filter_snippet_bundle_above_scde(self, min_download_rate: float = 13.0) -> List[MaterialsSchemaDefinitionsSnippetBundleRecord]:
        """Return SnippetBundle records in schema_definitions where download_rate_scde >= threshold."""
        return [r for r in self._mat_scde_snippe_registry.values() if r.download_rate_scde >= min_download_rate]

    def export_snippet_bundle_snapshot_scde(self) -> str:
        """Serialize SnippetBundle schema_definitions registry state as JSON snapshot."""
        mat_scde_snippe_rows = [
            {
                "id": r.snippet_bundle_id,
                "stage": r.materials_scde_stage,
                "download_rate": r.download_rate_scde,
                "score": r.compute_snippet_bundle_score_scde(),
            }
            for r in self._mat_scde_snippe_registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "schema_definitions", "entity": "SnippetBundle", "rows": mat_scde_snippe_rows}, indent=2)

@dataclass
class MaterialsSchemaDefinitionsSlideDeckRecord:
    """Entity Schema & Type Annotations record for SlideDeck in Materials (MAT)."""
    slide_deck_id: str
    materials_scde_stage: str = "DEPRECATED"
    version_num_scde: float = 20.5
    mat_scde_slide__tags: List[str] = field(default_factory=lambda: ["MAT", "scde", "slide_deck"])
    mat_scde_slide__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_slide_deck_score_scde(self, weight: float = 1.29) -> float:
        """Evaluate scde weighted version_num score for SlideDeck."""
        mat_scde_slide__raw = (self.version_num_scde * weight) + 3.5
        mat_scde_slide__clamped = max(17.0, min(70.0, mat_scde_slide__raw))
        return round(mat_scde_slide__clamped, 4)

    def validate_slide_deck_bounds_scde(self) -> Tuple[bool, List[str]]:
        """Verify SlideDeck schema_definitions invariants and version_num bounds [17.0, 70.0]."""
        mat_scde_slide__issues: List[str] = []
        if not self.slide_deck_id:
            mat_scde_slide__issues.append("MAT-scde-04: missing slide_deck_id")
        if self.version_num_scde < 17.0 or self.version_num_scde > 70.0:
            mat_scde_slide__issues.append(f"MAT-scde-04: version_num={self.version_num_scde} outside [17.0, 70.0]")
        if self.materials_scde_stage not in MAT_SCHEMA_DEFINITIONS_STATES:
            mat_scde_slide__issues.append(f"MAT-scde-04: invalid stage {self.materials_scde_stage}")
        return len(mat_scde_slide__issues) == 0, mat_scde_slide__issues


class MaterialsSchemaDefinitionsSlideDeckProcessor:
    """Entity Schema & Type Annotations processor for SlideDeck within Materials (MAT)."""

    MAT_SLIDE_DECK_LIMIT = 70
    MAT_SLIDE_DECK_FACTOR = 1.29

    def __init__(self):
        self._mat_scde_slide__registry: Dict[str, MaterialsSchemaDefinitionsSlideDeckRecord] = {}
        self._mat_scde_slide__audit: List[str] = []

    def upsert_slide_deck_scde(self, rec_id: str, value: float, stage: str = "DEPRECATED") -> MaterialsSchemaDefinitionsSlideDeckRecord:
        """Create or update SlideDeck record with version_num in schema_definitions."""
        mat_scde_slide__rec = MaterialsSchemaDefinitionsSlideDeckRecord(
            slide_deck_id=rec_id,
            materials_scde_stage=stage,
            version_num_scde=float(value),
        )
        self._mat_scde_slide__registry[rec_id] = mat_scde_slide__rec
        self._mat_scde_slide__audit.append(f"MAT:scde:SlideDeck:{rec_id}={value:.2f}")
        return mat_scde_slide__rec

    def audit_slide_deck_drift(self, mat_scde_slide__obs: List[float]) -> Dict[str, Any]:
        """Evaluate SlideDeck threshold drift and integrity digest."""
        mat_scde_slide__breaches = [x for x in mat_scde_slide__obs if x < 17.0 or x > 70.0]
        mat_scde_slide__digest_src = f"MAT:scde:SlideDeck:{len(mat_scde_slide__obs)}:{len(mat_scde_slide__breaches)}"
        mat_scde_slide__digest = hashlib.sha256(mat_scde_slide__digest_src.encode("utf-8")).hexdigest()[:16]
        mat_scde_slide__ratio = round(len(mat_scde_slide__breaches) / float(len(mat_scde_slide__obs)), 4) if mat_scde_slide__obs else 0.0
        return {
            "entity": "SlideDeck",
            "total": len(mat_scde_slide__obs),
            "breaches": len(mat_scde_slide__breaches),
            "breach_ratio": mat_scde_slide__ratio,
            "digest": mat_scde_slide__digest,
        }

    def filter_slide_deck_above_scde(self, min_version_num: float = 27.5) -> List[MaterialsSchemaDefinitionsSlideDeckRecord]:
        """Return SlideDeck records in schema_definitions where version_num_scde >= threshold."""
        return [r for r in self._mat_scde_slide__registry.values() if r.version_num_scde >= min_version_num]

    def export_slide_deck_snapshot_scde(self) -> str:
        """Serialize SlideDeck schema_definitions registry state as JSON snapshot."""
        mat_scde_slide__rows = [
            {
                "id": r.slide_deck_id,
                "stage": r.materials_scde_stage,
                "version_num": r.version_num_scde,
                "score": r.compute_slide_deck_score_scde(),
            }
            for r in self._mat_scde_slide__registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "schema_definitions", "entity": "SlideDeck", "rows": mat_scde_slide__rows}, indent=2)

@dataclass
class MaterialsSchemaDefinitionsDownloadQuotaRecord:
    """Entity Schema & Type Annotations record for DownloadQuota in Materials (MAT)."""
    download_quota_id: str
    materials_scde_stage: str = "UPLOADED"
    byte_size_scde: float = 6.3
    mat_scde_downlo_tags: List[str] = field(default_factory=lambda: ["MAT", "scde", "download_quota"])
    mat_scde_downlo_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_download_quota_score_scde(self, weight: float = 1.46) -> float:
        """Evaluate scde weighted byte_size score for DownloadQuota."""
        mat_scde_downlo_raw = (self.byte_size_scde * weight) + 3.3
        mat_scde_downlo_clamped = max(3.0, min(99.0, mat_scde_downlo_raw))
        return round(mat_scde_downlo_clamped, 4)

    def validate_download_quota_bounds_scde(self) -> Tuple[bool, List[str]]:
        """Verify DownloadQuota schema_definitions invariants and byte_size bounds [3.0, 99.0]."""
        mat_scde_downlo_issues: List[str] = []
        if not self.download_quota_id:
            mat_scde_downlo_issues.append("MAT-scde-05: missing download_quota_id")
        if self.byte_size_scde < 3.0 or self.byte_size_scde > 99.0:
            mat_scde_downlo_issues.append(f"MAT-scde-05: byte_size={self.byte_size_scde} outside [3.0, 99.0]")
        if self.materials_scde_stage not in MAT_SCHEMA_DEFINITIONS_STATES:
            mat_scde_downlo_issues.append(f"MAT-scde-05: invalid stage {self.materials_scde_stage}")
        return len(mat_scde_downlo_issues) == 0, mat_scde_downlo_issues


class MaterialsSchemaDefinitionsDownloadQuotaProcessor:
    """Entity Schema & Type Annotations processor for DownloadQuota within Materials (MAT)."""

    MAT_DOWNLOAD_QUOTA_LIMIT = 99
    MAT_DOWNLOAD_QUOTA_FACTOR = 1.46

    def __init__(self):
        self._mat_scde_downlo_registry: Dict[str, MaterialsSchemaDefinitionsDownloadQuotaRecord] = {}
        self._mat_scde_downlo_audit: List[str] = []

    def upsert_download_quota_scde(self, rec_id: str, value: float, stage: str = "UPLOADED") -> MaterialsSchemaDefinitionsDownloadQuotaRecord:
        """Create or update DownloadQuota record with byte_size in schema_definitions."""
        mat_scde_downlo_rec = MaterialsSchemaDefinitionsDownloadQuotaRecord(
            download_quota_id=rec_id,
            materials_scde_stage=stage,
            byte_size_scde=float(value),
        )
        self._mat_scde_downlo_registry[rec_id] = mat_scde_downlo_rec
        self._mat_scde_downlo_audit.append(f"MAT:scde:DownloadQuota:{rec_id}={value:.2f}")
        return mat_scde_downlo_rec

    def entropy_download_quota_buckets(self, mat_scde_downlo_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for DownloadQuota."""
        if not mat_scde_downlo_points:
            return {"entity": "DownloadQuota", "mode": "entropy_scde", "entropy": 0.0, "bins": bins}
        mat_scde_downlo_lo, mat_scde_downlo_hi = min(mat_scde_downlo_points), max(mat_scde_downlo_points)
        mat_scde_downlo_span = (mat_scde_downlo_hi - mat_scde_downlo_lo) or 1.0
        mat_scde_downlo_hist = [0] * bins
        for mat_scde_downlo_p in mat_scde_downlo_points:
            mat_scde_downlo_bi = min(bins - 1, int(((mat_scde_downlo_p - mat_scde_downlo_lo) / mat_scde_downlo_span) * bins))
            mat_scde_downlo_hist[mat_scde_downlo_bi] += 1
        mat_scde_downlo_tot = float(len(mat_scde_downlo_points))
        mat_scde_downlo_ent = -sum((c / mat_scde_downlo_tot) * math.log2(c / mat_scde_downlo_tot) for c in mat_scde_downlo_hist if c > 0)
        return {
            "entity": "DownloadQuota",
            "bins": mat_scde_downlo_hist,
            "entropy": round(mat_scde_downlo_ent, 4),
        }

    def filter_download_quota_above_scde(self, min_byte_size: float = 17.0) -> List[MaterialsSchemaDefinitionsDownloadQuotaRecord]:
        """Return DownloadQuota records in schema_definitions where byte_size_scde >= threshold."""
        return [r for r in self._mat_scde_downlo_registry.values() if r.byte_size_scde >= min_byte_size]

    def export_download_quota_snapshot_scde(self) -> str:
        """Serialize DownloadQuota schema_definitions registry state as JSON snapshot."""
        mat_scde_downlo_rows = [
            {
                "id": r.download_quota_id,
                "stage": r.materials_scde_stage,
                "byte_size": r.byte_size_scde,
                "score": r.compute_download_quota_score_scde(),
            }
            for r in self._mat_scde_downlo_registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "schema_definitions", "entity": "DownloadQuota", "rows": mat_scde_downlo_rows}, indent=2)

@dataclass
class MaterialsSchemaDefinitionsVersionTagRecord:
    """Entity Schema & Type Annotations record for VersionTag in Materials (MAT)."""
    version_tag_id: str
    materials_scde_stage: str = "INDEXED"
    checksum_ops_scde: float = 17.1
    mat_scde_versio_tags: List[str] = field(default_factory=lambda: ["MAT", "scde", "version_tag"])
    mat_scde_versio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_version_tag_score_scde(self, weight: float = 1.63) -> float:
        """Evaluate scde weighted checksum_ops score for VersionTag."""
        mat_scde_versio_raw = (self.checksum_ops_scde * weight) + 3.1
        mat_scde_versio_clamped = max(14.0, min(128.0, mat_scde_versio_raw))
        return round(mat_scde_versio_clamped, 4)

    def validate_version_tag_bounds_scde(self) -> Tuple[bool, List[str]]:
        """Verify VersionTag schema_definitions invariants and checksum_ops bounds [14.0, 128.0]."""
        mat_scde_versio_issues: List[str] = []
        if not self.version_tag_id:
            mat_scde_versio_issues.append("MAT-scde-06: missing version_tag_id")
        if self.checksum_ops_scde < 14.0 or self.checksum_ops_scde > 128.0:
            mat_scde_versio_issues.append(f"MAT-scde-06: checksum_ops={self.checksum_ops_scde} outside [14.0, 128.0]")
        if self.materials_scde_stage not in MAT_SCHEMA_DEFINITIONS_STATES:
            mat_scde_versio_issues.append(f"MAT-scde-06: invalid stage {self.materials_scde_stage}")
        return len(mat_scde_versio_issues) == 0, mat_scde_versio_issues


class MaterialsSchemaDefinitionsVersionTagProcessor:
    """Entity Schema & Type Annotations processor for VersionTag within Materials (MAT)."""

    MAT_VERSION_TAG_LIMIT = 128
    MAT_VERSION_TAG_FACTOR = 1.63

    def __init__(self):
        self._mat_scde_versio_registry: Dict[str, MaterialsSchemaDefinitionsVersionTagRecord] = {}
        self._mat_scde_versio_audit: List[str] = []

    def upsert_version_tag_scde(self, rec_id: str, value: float, stage: str = "INDEXED") -> MaterialsSchemaDefinitionsVersionTagRecord:
        """Create or update VersionTag record with checksum_ops in schema_definitions."""
        mat_scde_versio_rec = MaterialsSchemaDefinitionsVersionTagRecord(
            version_tag_id=rec_id,
            materials_scde_stage=stage,
            checksum_ops_scde=float(value),
        )
        self._mat_scde_versio_registry[rec_id] = mat_scde_versio_rec
        self._mat_scde_versio_audit.append(f"MAT:scde:VersionTag:{rec_id}={value:.2f}")
        return mat_scde_versio_rec

    def evaluate_version_tag_cohort(self, mat_scde_versio_samples: List[float]) -> Dict[str, Any]:
        """Compute VersionTag cohort dispersion and z-score outlier count."""
        if not mat_scde_versio_samples:
            return {"entity": "VersionTag", "mode": "zscore_scde", "count": 0, "mean": 0.0, "outliers": 0}
        mat_scde_versio_scaled = [round((v * self.MAT_VERSION_TAG_FACTOR) + 3.1, 4) for v in mat_scde_versio_samples]
        mat_scde_versio_n = len(mat_scde_versio_scaled)
        mat_scde_versio_mean = sum(mat_scde_versio_scaled) / float(mat_scde_versio_n)
        mat_scde_versio_var = sum((x - mat_scde_versio_mean) ** 2 for x in mat_scde_versio_scaled) / float(mat_scde_versio_n)
        mat_scde_versio_std = math.sqrt(mat_scde_versio_var) or 1e-6
        mat_scde_versio_outliers = sum(1 for x in mat_scde_versio_scaled if abs(x - mat_scde_versio_mean) > 2.0 * mat_scde_versio_std)
        return {
            "entity": "VersionTag",
            "metric": "checksum_ops",
            "count": mat_scde_versio_n,
            "mean": round(mat_scde_versio_mean, 4),
            "std_dev": round(mat_scde_versio_std, 4),
            "outliers": mat_scde_versio_outliers,
        }

    def filter_version_tag_above_scde(self, min_checksum_ops: float = 31.5) -> List[MaterialsSchemaDefinitionsVersionTagRecord]:
        """Return VersionTag records in schema_definitions where checksum_ops_scde >= threshold."""
        return [r for r in self._mat_scde_versio_registry.values() if r.checksum_ops_scde >= min_checksum_ops]

    def export_version_tag_snapshot_scde(self) -> str:
        """Serialize VersionTag schema_definitions registry state as JSON snapshot."""
        mat_scde_versio_rows = [
            {
                "id": r.version_tag_id,
                "stage": r.materials_scde_stage,
                "checksum_ops": r.checksum_ops_scde,
                "score": r.compute_version_tag_score_scde(),
            }
            for r in self._mat_scde_versio_registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "schema_definitions", "entity": "VersionTag", "rows": mat_scde_versio_rows}, indent=2)
