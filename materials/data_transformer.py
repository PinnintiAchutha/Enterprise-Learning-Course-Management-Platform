"""Enterprise LMS Materials: ETL Data Transformer.

Domain Code: MAT | Module: materials.data_transformer
Implements field normalization, enrichment mapping, and schema projection for StudyPacket, AssetChecksum, and SnippetBundle.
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

MAT_DATA_TRANSFORMER_VERSION = "2.6.8"
MAT_DATA_TRANSFORMER_SEED = 268
MAT_DATA_TRANSFORMER_STATES = ('UPLOADED', 'INDEXED', 'SHARED', 'DEPRECATED')
MAT_DATA_TRANSFORMER_METRICS = ('byte_size', 'checksum_ops', 'download_rate', 'version_num')


@dataclass
class MaterialsDataTransformerDescriptor:
    """Typed descriptor for Materials StudyPacket (MAT)."""
    materials_uid: str = field(default_factory=lambda: f"MAT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "StudyPacket"
    lifecycle_state: str = "UPLOADED"
    byte_size: float = 0.43
    checksum_ops: float = 2.4
    download_rate: float = 98.0
    version_num: float = 1.8
    labels: List[str] = field(default_factory=lambda: ["materials", "mat", "data_transformer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_mat(self) -> str:
        """Generate deterministic SHA-256 signature for StudyPacket."""
        raw_str = f"{self.materials_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.byte_size:.4f}|mat_data_transformer_268"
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

class MaterialsDataTransformerService:
    """Specialized ETL Data Transformer controller for Materials (MAT)."""

    def __init__(self, capacity: int = 368):
        self.capacity = capacity
        self._materials_data_transformer_items: Dict[str, MaterialsDataTransformerDescriptor] = {}
        self._materials_data_transformer_events: List[str] = []

    def register_study_packet_mat(self, item: MaterialsDataTransformerDescriptor) -> MaterialsDataTransformerDescriptor:
        """Register StudyPacket descriptor inside Materials data_transformer."""
        uid = item.materials_uid
        self._materials_data_transformer_items[uid] = item
        self._materials_data_transformer_events.append(f"MAT:DATA_TRANSFORMER:REG:{uid}")
        return item

    def summarize_asset_checksum_mat(self) -> Dict[str, Any]:
        """Summarize byte_size and checksum_ops across registered AssetChecksum records."""
        items = list(self._materials_data_transformer_items.values())
        if not items:
            return {"domain": "materials", "archetype": "data_transformer", "count": 0, "byte_size_avg": 0.0}
        avg_m0 = sum(getattr(it, "byte_size", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "checksum_ops", 0.0) for it in items) / len(items)
        return {
            "domain": "materials",
            "archetype": "data_transformer",
            "count": len(items),
            "byte_size_avg": round(avg_m0, 4),
            "checksum_ops_avg": round(avg_m1, 4),
        }

@dataclass
class MaterialsDataTransformerStudyPacketRecord:
    """ETL Data Transformer record for StudyPacket in Materials (MAT)."""
    study_packet_id: str
    materials_datr_stage: str = "UPLOADED"
    byte_size_datr: float = 19.5
    mat_datr_study__tags: List[str] = field(default_factory=lambda: ["MAT", "datr", "study_packet"])
    mat_datr_study__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_study_packet_score_datr(self, weight: float = 1.13) -> float:
        """Evaluate datr weighted byte_size score for StudyPacket."""
        mat_datr_study__raw = (self.byte_size_datr * weight) + 0.5
        mat_datr_study__clamped = max(19.0, min(168.0, mat_datr_study__raw))
        return round(mat_datr_study__clamped, 4)

    def validate_study_packet_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify StudyPacket data_transformer invariants and byte_size bounds [19.0, 168.0]."""
        mat_datr_study__issues: List[str] = []
        if not self.study_packet_id:
            mat_datr_study__issues.append("MAT-datr-01: missing study_packet_id")
        if self.byte_size_datr < 19.0 or self.byte_size_datr > 168.0:
            mat_datr_study__issues.append(f"MAT-datr-01: byte_size={self.byte_size_datr} outside [19.0, 168.0]")
        if self.materials_datr_stage not in MAT_DATA_TRANSFORMER_STATES:
            mat_datr_study__issues.append(f"MAT-datr-01: invalid stage {self.materials_datr_stage}")
        return len(mat_datr_study__issues) == 0, mat_datr_study__issues


class MaterialsDataTransformerStudyPacketProcessor:
    """ETL Data Transformer processor for StudyPacket within Materials (MAT)."""

    MAT_STUDY_PACKET_LIMIT = 168
    MAT_STUDY_PACKET_FACTOR = 1.13

    def __init__(self):
        self._mat_datr_study__registry: Dict[str, MaterialsDataTransformerStudyPacketRecord] = {}
        self._mat_datr_study__audit: List[str] = []

    def upsert_study_packet_datr(self, rec_id: str, value: float, stage: str = "UPLOADED") -> MaterialsDataTransformerStudyPacketRecord:
        """Create or update StudyPacket record with byte_size in data_transformer."""
        mat_datr_study__rec = MaterialsDataTransformerStudyPacketRecord(
            study_packet_id=rec_id,
            materials_datr_stage=stage,
            byte_size_datr=float(value),
        )
        self._mat_datr_study__registry[rec_id] = mat_datr_study__rec
        self._mat_datr_study__audit.append(f"MAT:datr:StudyPacket:{rec_id}={value:.2f}")
        return mat_datr_study__rec

    def evaluate_study_packet_cohort(self, mat_datr_study__samples: List[float]) -> Dict[str, Any]:
        """Compute StudyPacket cohort dispersion and z-score outlier count."""
        if not mat_datr_study__samples:
            return {"entity": "StudyPacket", "mode": "zscore_datr", "count": 0, "mean": 0.0, "outliers": 0}
        mat_datr_study__scaled = [round((v * self.MAT_STUDY_PACKET_FACTOR) + 0.5, 4) for v in mat_datr_study__samples]
        mat_datr_study__n = len(mat_datr_study__scaled)
        mat_datr_study__mean = sum(mat_datr_study__scaled) / float(mat_datr_study__n)
        mat_datr_study__var = sum((x - mat_datr_study__mean) ** 2 for x in mat_datr_study__scaled) / float(mat_datr_study__n)
        mat_datr_study__std = math.sqrt(mat_datr_study__var) or 1e-6
        mat_datr_study__outliers = sum(1 for x in mat_datr_study__scaled if abs(x - mat_datr_study__mean) > 2.0 * mat_datr_study__std)
        return {
            "entity": "StudyPacket",
            "metric": "byte_size",
            "count": mat_datr_study__n,
            "mean": round(mat_datr_study__mean, 4),
            "std_dev": round(mat_datr_study__std, 4),
            "outliers": mat_datr_study__outliers,
        }

    def filter_study_packet_above_datr(self, min_byte_size: float = 19.0) -> List[MaterialsDataTransformerStudyPacketRecord]:
        """Return StudyPacket records in data_transformer where byte_size_datr >= threshold."""
        return [r for r in self._mat_datr_study__registry.values() if r.byte_size_datr >= min_byte_size]

    def export_study_packet_snapshot_datr(self) -> str:
        """Serialize StudyPacket data_transformer registry state as JSON snapshot."""
        mat_datr_study__rows = [
            {
                "id": r.study_packet_id,
                "stage": r.materials_datr_stage,
                "byte_size": r.byte_size_datr,
                "score": r.compute_study_packet_score_datr(),
            }
            for r in self._mat_datr_study__registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "data_transformer", "entity": "StudyPacket", "rows": mat_datr_study__rows}, indent=2)

@dataclass
class MaterialsDataTransformerAssetChecksumRecord:
    """ETL Data Transformer record for AssetChecksum in Materials (MAT)."""
    asset_checksum_id: str
    materials_datr_stage: str = "INDEXED"
    checksum_ops_datr: float = 8.8
    mat_datr_asset__tags: List[str] = field(default_factory=lambda: ["MAT", "datr", "asset_checksum"])
    mat_datr_asset__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_asset_checksum_score_datr(self, weight: float = 1.3) -> float:
        """Evaluate datr weighted checksum_ops score for AssetChecksum."""
        mat_datr_asset__raw = (self.checksum_ops_datr * weight) + 3.8
        mat_datr_asset__clamped = max(5.0, min(197.0, mat_datr_asset__raw))
        return round(mat_datr_asset__clamped, 4)

    def validate_asset_checksum_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify AssetChecksum data_transformer invariants and checksum_ops bounds [5.0, 197.0]."""
        mat_datr_asset__issues: List[str] = []
        if not self.asset_checksum_id:
            mat_datr_asset__issues.append("MAT-datr-02: missing asset_checksum_id")
        if self.checksum_ops_datr < 5.0 or self.checksum_ops_datr > 197.0:
            mat_datr_asset__issues.append(f"MAT-datr-02: checksum_ops={self.checksum_ops_datr} outside [5.0, 197.0]")
        if self.materials_datr_stage not in MAT_DATA_TRANSFORMER_STATES:
            mat_datr_asset__issues.append(f"MAT-datr-02: invalid stage {self.materials_datr_stage}")
        return len(mat_datr_asset__issues) == 0, mat_datr_asset__issues


class MaterialsDataTransformerAssetChecksumProcessor:
    """ETL Data Transformer processor for AssetChecksum within Materials (MAT)."""

    MAT_ASSET_CHECKSUM_LIMIT = 197
    MAT_ASSET_CHECKSUM_FACTOR = 1.3

    def __init__(self):
        self._mat_datr_asset__registry: Dict[str, MaterialsDataTransformerAssetChecksumRecord] = {}
        self._mat_datr_asset__audit: List[str] = []

    def upsert_asset_checksum_datr(self, rec_id: str, value: float, stage: str = "INDEXED") -> MaterialsDataTransformerAssetChecksumRecord:
        """Create or update AssetChecksum record with checksum_ops in data_transformer."""
        mat_datr_asset__rec = MaterialsDataTransformerAssetChecksumRecord(
            asset_checksum_id=rec_id,
            materials_datr_stage=stage,
            checksum_ops_datr=float(value),
        )
        self._mat_datr_asset__registry[rec_id] = mat_datr_asset__rec
        self._mat_datr_asset__audit.append(f"MAT:datr:AssetChecksum:{rec_id}={value:.2f}")
        return mat_datr_asset__rec

    def smooth_asset_checksum_series(self, mat_datr_asset__series: List[float], alpha: float = 0.44) -> Dict[str, Any]:
        """Apply exponential smoothing over AssetChecksum checksum_ops time series."""
        if not mat_datr_asset__series:
            return {"entity": "AssetChecksum", "mode": "ema_datr", "ema": 0.0, "slope": 0.0}
        mat_datr_asset__ema = mat_datr_asset__series[0] * self.MAT_ASSET_CHECKSUM_FACTOR
        mat_datr_asset__prev = mat_datr_asset__ema
        for mat_datr_asset__pt in mat_datr_asset__series[1:]:
            mat_datr_asset__prev = mat_datr_asset__ema
            mat_datr_asset__adj = (mat_datr_asset__pt * self.MAT_ASSET_CHECKSUM_FACTOR) + 3.8
            mat_datr_asset__ema = (alpha * mat_datr_asset__adj) + ((1.0 - alpha) * mat_datr_asset__ema)
        return {
            "entity": "AssetChecksum",
            "metric": "checksum_ops",
            "ema": round(mat_datr_asset__ema, 4),
            "slope": round(mat_datr_asset__ema - mat_datr_asset__prev, 4),
        }

    def filter_asset_checksum_above_datr(self, min_checksum_ops: float = 8.5) -> List[MaterialsDataTransformerAssetChecksumRecord]:
        """Return AssetChecksum records in data_transformer where checksum_ops_datr >= threshold."""
        return [r for r in self._mat_datr_asset__registry.values() if r.checksum_ops_datr >= min_checksum_ops]

    def export_asset_checksum_snapshot_datr(self) -> str:
        """Serialize AssetChecksum data_transformer registry state as JSON snapshot."""
        mat_datr_asset__rows = [
            {
                "id": r.asset_checksum_id,
                "stage": r.materials_datr_stage,
                "checksum_ops": r.checksum_ops_datr,
                "score": r.compute_asset_checksum_score_datr(),
            }
            for r in self._mat_datr_asset__registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "data_transformer", "entity": "AssetChecksum", "rows": mat_datr_asset__rows}, indent=2)

@dataclass
class MaterialsDataTransformerSnippetBundleRecord:
    """ETL Data Transformer record for SnippetBundle in Materials (MAT)."""
    snippet_bundle_id: str
    materials_datr_stage: str = "SHARED"
    download_rate_datr: float = 18.4
    mat_datr_snippe_tags: List[str] = field(default_factory=lambda: ["MAT", "datr", "snippet_bundle"])
    mat_datr_snippe_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_snippet_bundle_score_datr(self, weight: float = 1.47) -> float:
        """Evaluate datr weighted download_rate score for SnippetBundle."""
        mat_datr_snippe_raw = (self.download_rate_datr * weight) + 2.4
        mat_datr_snippe_clamped = max(16.0, min(76.0, mat_datr_snippe_raw))
        return round(mat_datr_snippe_clamped, 4)

    def validate_snippet_bundle_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify SnippetBundle data_transformer invariants and download_rate bounds [16.0, 76.0]."""
        mat_datr_snippe_issues: List[str] = []
        if not self.snippet_bundle_id:
            mat_datr_snippe_issues.append("MAT-datr-03: missing snippet_bundle_id")
        if self.download_rate_datr < 16.0 or self.download_rate_datr > 76.0:
            mat_datr_snippe_issues.append(f"MAT-datr-03: download_rate={self.download_rate_datr} outside [16.0, 76.0]")
        if self.materials_datr_stage not in MAT_DATA_TRANSFORMER_STATES:
            mat_datr_snippe_issues.append(f"MAT-datr-03: invalid stage {self.materials_datr_stage}")
        return len(mat_datr_snippe_issues) == 0, mat_datr_snippe_issues


class MaterialsDataTransformerSnippetBundleProcessor:
    """ETL Data Transformer processor for SnippetBundle within Materials (MAT)."""

    MAT_SNIPPET_BUNDLE_LIMIT = 76
    MAT_SNIPPET_BUNDLE_FACTOR = 1.47

    def __init__(self):
        self._mat_datr_snippe_registry: Dict[str, MaterialsDataTransformerSnippetBundleRecord] = {}
        self._mat_datr_snippe_audit: List[str] = []

    def upsert_snippet_bundle_datr(self, rec_id: str, value: float, stage: str = "SHARED") -> MaterialsDataTransformerSnippetBundleRecord:
        """Create or update SnippetBundle record with download_rate in data_transformer."""
        mat_datr_snippe_rec = MaterialsDataTransformerSnippetBundleRecord(
            snippet_bundle_id=rec_id,
            materials_datr_stage=stage,
            download_rate_datr=float(value),
        )
        self._mat_datr_snippe_registry[rec_id] = mat_datr_snippe_rec
        self._mat_datr_snippe_audit.append(f"MAT:datr:SnippetBundle:{rec_id}={value:.2f}")
        return mat_datr_snippe_rec

    def quantiles_snippet_bundle_band(self, mat_datr_snippe_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for SnippetBundle download_rate."""
        if not mat_datr_snippe_values:
            return {"entity": "SnippetBundle", "mode": "quantile_datr", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        mat_datr_snippe_sorted = sorted(round(v * self.MAT_SNIPPET_BUNDLE_FACTOR + 2.4, 4) for v in mat_datr_snippe_values)
        mat_datr_snippe_k = len(mat_datr_snippe_sorted) - 1
        mat_datr_snippe_p25 = mat_datr_snippe_sorted[int(0.25 * mat_datr_snippe_k)]
        mat_datr_snippe_p50 = mat_datr_snippe_sorted[int(0.50 * mat_datr_snippe_k)]
        mat_datr_snippe_p90 = mat_datr_snippe_sorted[int(0.90 * mat_datr_snippe_k)]
        return {
            "entity": "SnippetBundle",
            "metric": "download_rate",
            "p25": mat_datr_snippe_p25,
            "p50": mat_datr_snippe_p50,
            "p90": mat_datr_snippe_p90,
        }

    def filter_snippet_bundle_above_datr(self, min_download_rate: float = 23.0) -> List[MaterialsDataTransformerSnippetBundleRecord]:
        """Return SnippetBundle records in data_transformer where download_rate_datr >= threshold."""
        return [r for r in self._mat_datr_snippe_registry.values() if r.download_rate_datr >= min_download_rate]

    def export_snippet_bundle_snapshot_datr(self) -> str:
        """Serialize SnippetBundle data_transformer registry state as JSON snapshot."""
        mat_datr_snippe_rows = [
            {
                "id": r.snippet_bundle_id,
                "stage": r.materials_datr_stage,
                "download_rate": r.download_rate_datr,
                "score": r.compute_snippet_bundle_score_datr(),
            }
            for r in self._mat_datr_snippe_registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "data_transformer", "entity": "SnippetBundle", "rows": mat_datr_snippe_rows}, indent=2)

@dataclass
class MaterialsDataTransformerSlideDeckRecord:
    """ETL Data Transformer record for SlideDeck in Materials (MAT)."""
    slide_deck_id: str
    materials_datr_stage: str = "DEPRECATED"
    version_num_datr: float = 3.0
    mat_datr_slide__tags: List[str] = field(default_factory=lambda: ["MAT", "datr", "slide_deck"])
    mat_datr_slide__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_slide_deck_score_datr(self, weight: float = 1.64) -> float:
        """Evaluate datr weighted version_num score for SlideDeck."""
        mat_datr_slide__raw = (self.version_num_datr * weight) + 1.0
        mat_datr_slide__clamped = max(2.0, min(105.0, mat_datr_slide__raw))
        return round(mat_datr_slide__clamped, 4)

    def validate_slide_deck_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify SlideDeck data_transformer invariants and version_num bounds [2.0, 105.0]."""
        mat_datr_slide__issues: List[str] = []
        if not self.slide_deck_id:
            mat_datr_slide__issues.append("MAT-datr-04: missing slide_deck_id")
        if self.version_num_datr < 2.0 or self.version_num_datr > 105.0:
            mat_datr_slide__issues.append(f"MAT-datr-04: version_num={self.version_num_datr} outside [2.0, 105.0]")
        if self.materials_datr_stage not in MAT_DATA_TRANSFORMER_STATES:
            mat_datr_slide__issues.append(f"MAT-datr-04: invalid stage {self.materials_datr_stage}")
        return len(mat_datr_slide__issues) == 0, mat_datr_slide__issues


class MaterialsDataTransformerSlideDeckProcessor:
    """ETL Data Transformer processor for SlideDeck within Materials (MAT)."""

    MAT_SLIDE_DECK_LIMIT = 105
    MAT_SLIDE_DECK_FACTOR = 1.64

    def __init__(self):
        self._mat_datr_slide__registry: Dict[str, MaterialsDataTransformerSlideDeckRecord] = {}
        self._mat_datr_slide__audit: List[str] = []

    def upsert_slide_deck_datr(self, rec_id: str, value: float, stage: str = "DEPRECATED") -> MaterialsDataTransformerSlideDeckRecord:
        """Create or update SlideDeck record with version_num in data_transformer."""
        mat_datr_slide__rec = MaterialsDataTransformerSlideDeckRecord(
            slide_deck_id=rec_id,
            materials_datr_stage=stage,
            version_num_datr=float(value),
        )
        self._mat_datr_slide__registry[rec_id] = mat_datr_slide__rec
        self._mat_datr_slide__audit.append(f"MAT:datr:SlideDeck:{rec_id}={value:.2f}")
        return mat_datr_slide__rec

    def audit_slide_deck_drift(self, mat_datr_slide__obs: List[float]) -> Dict[str, Any]:
        """Evaluate SlideDeck threshold drift and integrity digest."""
        mat_datr_slide__breaches = [x for x in mat_datr_slide__obs if x < 2.0 or x > 105.0]
        mat_datr_slide__digest_src = f"MAT:datr:SlideDeck:{len(mat_datr_slide__obs)}:{len(mat_datr_slide__breaches)}"
        mat_datr_slide__digest = hashlib.sha256(mat_datr_slide__digest_src.encode("utf-8")).hexdigest()[:16]
        mat_datr_slide__ratio = round(len(mat_datr_slide__breaches) / float(len(mat_datr_slide__obs)), 4) if mat_datr_slide__obs else 0.0
        return {
            "entity": "SlideDeck",
            "total": len(mat_datr_slide__obs),
            "breaches": len(mat_datr_slide__breaches),
            "breach_ratio": mat_datr_slide__ratio,
            "digest": mat_datr_slide__digest,
        }

    def filter_slide_deck_above_datr(self, min_version_num: float = 12.5) -> List[MaterialsDataTransformerSlideDeckRecord]:
        """Return SlideDeck records in data_transformer where version_num_datr >= threshold."""
        return [r for r in self._mat_datr_slide__registry.values() if r.version_num_datr >= min_version_num]

    def export_slide_deck_snapshot_datr(self) -> str:
        """Serialize SlideDeck data_transformer registry state as JSON snapshot."""
        mat_datr_slide__rows = [
            {
                "id": r.slide_deck_id,
                "stage": r.materials_datr_stage,
                "version_num": r.version_num_datr,
                "score": r.compute_slide_deck_score_datr(),
            }
            for r in self._mat_datr_slide__registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "data_transformer", "entity": "SlideDeck", "rows": mat_datr_slide__rows}, indent=2)

@dataclass
class MaterialsDataTransformerDownloadQuotaRecord:
    """ETL Data Transformer record for DownloadQuota in Materials (MAT)."""
    download_quota_id: str
    materials_datr_stage: str = "UPLOADED"
    byte_size_datr: float = 17.3
    mat_datr_downlo_tags: List[str] = field(default_factory=lambda: ["MAT", "datr", "download_quota"])
    mat_datr_downlo_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_download_quota_score_datr(self, weight: float = 1.81) -> float:
        """Evaluate datr weighted byte_size score for DownloadQuota."""
        mat_datr_downlo_raw = (self.byte_size_datr * weight) + 4.3
        mat_datr_downlo_clamped = max(13.0, min(134.0, mat_datr_downlo_raw))
        return round(mat_datr_downlo_clamped, 4)

    def validate_download_quota_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify DownloadQuota data_transformer invariants and byte_size bounds [13.0, 134.0]."""
        mat_datr_downlo_issues: List[str] = []
        if not self.download_quota_id:
            mat_datr_downlo_issues.append("MAT-datr-05: missing download_quota_id")
        if self.byte_size_datr < 13.0 or self.byte_size_datr > 134.0:
            mat_datr_downlo_issues.append(f"MAT-datr-05: byte_size={self.byte_size_datr} outside [13.0, 134.0]")
        if self.materials_datr_stage not in MAT_DATA_TRANSFORMER_STATES:
            mat_datr_downlo_issues.append(f"MAT-datr-05: invalid stage {self.materials_datr_stage}")
        return len(mat_datr_downlo_issues) == 0, mat_datr_downlo_issues


class MaterialsDataTransformerDownloadQuotaProcessor:
    """ETL Data Transformer processor for DownloadQuota within Materials (MAT)."""

    MAT_DOWNLOAD_QUOTA_LIMIT = 134
    MAT_DOWNLOAD_QUOTA_FACTOR = 1.81

    def __init__(self):
        self._mat_datr_downlo_registry: Dict[str, MaterialsDataTransformerDownloadQuotaRecord] = {}
        self._mat_datr_downlo_audit: List[str] = []

    def upsert_download_quota_datr(self, rec_id: str, value: float, stage: str = "UPLOADED") -> MaterialsDataTransformerDownloadQuotaRecord:
        """Create or update DownloadQuota record with byte_size in data_transformer."""
        mat_datr_downlo_rec = MaterialsDataTransformerDownloadQuotaRecord(
            download_quota_id=rec_id,
            materials_datr_stage=stage,
            byte_size_datr=float(value),
        )
        self._mat_datr_downlo_registry[rec_id] = mat_datr_downlo_rec
        self._mat_datr_downlo_audit.append(f"MAT:datr:DownloadQuota:{rec_id}={value:.2f}")
        return mat_datr_downlo_rec

    def entropy_download_quota_buckets(self, mat_datr_downlo_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for DownloadQuota."""
        if not mat_datr_downlo_points:
            return {"entity": "DownloadQuota", "mode": "entropy_datr", "entropy": 0.0, "bins": bins}
        mat_datr_downlo_lo, mat_datr_downlo_hi = min(mat_datr_downlo_points), max(mat_datr_downlo_points)
        mat_datr_downlo_span = (mat_datr_downlo_hi - mat_datr_downlo_lo) or 1.0
        mat_datr_downlo_hist = [0] * bins
        for mat_datr_downlo_p in mat_datr_downlo_points:
            mat_datr_downlo_bi = min(bins - 1, int(((mat_datr_downlo_p - mat_datr_downlo_lo) / mat_datr_downlo_span) * bins))
            mat_datr_downlo_hist[mat_datr_downlo_bi] += 1
        mat_datr_downlo_tot = float(len(mat_datr_downlo_points))
        mat_datr_downlo_ent = -sum((c / mat_datr_downlo_tot) * math.log2(c / mat_datr_downlo_tot) for c in mat_datr_downlo_hist if c > 0)
        return {
            "entity": "DownloadQuota",
            "bins": mat_datr_downlo_hist,
            "entropy": round(mat_datr_downlo_ent, 4),
        }

    def filter_download_quota_above_datr(self, min_byte_size: float = 27.0) -> List[MaterialsDataTransformerDownloadQuotaRecord]:
        """Return DownloadQuota records in data_transformer where byte_size_datr >= threshold."""
        return [r for r in self._mat_datr_downlo_registry.values() if r.byte_size_datr >= min_byte_size]

    def export_download_quota_snapshot_datr(self) -> str:
        """Serialize DownloadQuota data_transformer registry state as JSON snapshot."""
        mat_datr_downlo_rows = [
            {
                "id": r.download_quota_id,
                "stage": r.materials_datr_stage,
                "byte_size": r.byte_size_datr,
                "score": r.compute_download_quota_score_datr(),
            }
            for r in self._mat_datr_downlo_registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "data_transformer", "entity": "DownloadQuota", "rows": mat_datr_downlo_rows}, indent=2)

@dataclass
class MaterialsDataTransformerVersionTagRecord:
    """ETL Data Transformer record for VersionTag in Materials (MAT)."""
    version_tag_id: str
    materials_datr_stage: str = "INDEXED"
    checksum_ops_datr: float = 26.9
    mat_datr_versio_tags: List[str] = field(default_factory=lambda: ["MAT", "datr", "version_tag"])
    mat_datr_versio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_version_tag_score_datr(self, weight: float = 1.13) -> float:
        """Evaluate datr weighted checksum_ops score for VersionTag."""
        mat_datr_versio_raw = (self.checksum_ops_datr * weight) + 2.9
        mat_datr_versio_clamped = max(24.0, min(163.0, mat_datr_versio_raw))
        return round(mat_datr_versio_clamped, 4)

    def validate_version_tag_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify VersionTag data_transformer invariants and checksum_ops bounds [24.0, 163.0]."""
        mat_datr_versio_issues: List[str] = []
        if not self.version_tag_id:
            mat_datr_versio_issues.append("MAT-datr-06: missing version_tag_id")
        if self.checksum_ops_datr < 24.0 or self.checksum_ops_datr > 163.0:
            mat_datr_versio_issues.append(f"MAT-datr-06: checksum_ops={self.checksum_ops_datr} outside [24.0, 163.0]")
        if self.materials_datr_stage not in MAT_DATA_TRANSFORMER_STATES:
            mat_datr_versio_issues.append(f"MAT-datr-06: invalid stage {self.materials_datr_stage}")
        return len(mat_datr_versio_issues) == 0, mat_datr_versio_issues


class MaterialsDataTransformerVersionTagProcessor:
    """ETL Data Transformer processor for VersionTag within Materials (MAT)."""

    MAT_VERSION_TAG_LIMIT = 163
    MAT_VERSION_TAG_FACTOR = 1.13

    def __init__(self):
        self._mat_datr_versio_registry: Dict[str, MaterialsDataTransformerVersionTagRecord] = {}
        self._mat_datr_versio_audit: List[str] = []

    def upsert_version_tag_datr(self, rec_id: str, value: float, stage: str = "INDEXED") -> MaterialsDataTransformerVersionTagRecord:
        """Create or update VersionTag record with checksum_ops in data_transformer."""
        mat_datr_versio_rec = MaterialsDataTransformerVersionTagRecord(
            version_tag_id=rec_id,
            materials_datr_stage=stage,
            checksum_ops_datr=float(value),
        )
        self._mat_datr_versio_registry[rec_id] = mat_datr_versio_rec
        self._mat_datr_versio_audit.append(f"MAT:datr:VersionTag:{rec_id}={value:.2f}")
        return mat_datr_versio_rec

    def evaluate_version_tag_cohort(self, mat_datr_versio_samples: List[float]) -> Dict[str, Any]:
        """Compute VersionTag cohort dispersion and z-score outlier count."""
        if not mat_datr_versio_samples:
            return {"entity": "VersionTag", "mode": "zscore_datr", "count": 0, "mean": 0.0, "outliers": 0}
        mat_datr_versio_scaled = [round((v * self.MAT_VERSION_TAG_FACTOR) + 2.9, 4) for v in mat_datr_versio_samples]
        mat_datr_versio_n = len(mat_datr_versio_scaled)
        mat_datr_versio_mean = sum(mat_datr_versio_scaled) / float(mat_datr_versio_n)
        mat_datr_versio_var = sum((x - mat_datr_versio_mean) ** 2 for x in mat_datr_versio_scaled) / float(mat_datr_versio_n)
        mat_datr_versio_std = math.sqrt(mat_datr_versio_var) or 1e-6
        mat_datr_versio_outliers = sum(1 for x in mat_datr_versio_scaled if abs(x - mat_datr_versio_mean) > 2.0 * mat_datr_versio_std)
        return {
            "entity": "VersionTag",
            "metric": "checksum_ops",
            "count": mat_datr_versio_n,
            "mean": round(mat_datr_versio_mean, 4),
            "std_dev": round(mat_datr_versio_std, 4),
            "outliers": mat_datr_versio_outliers,
        }

    def filter_version_tag_above_datr(self, min_checksum_ops: float = 41.5) -> List[MaterialsDataTransformerVersionTagRecord]:
        """Return VersionTag records in data_transformer where checksum_ops_datr >= threshold."""
        return [r for r in self._mat_datr_versio_registry.values() if r.checksum_ops_datr >= min_checksum_ops]

    def export_version_tag_snapshot_datr(self) -> str:
        """Serialize VersionTag data_transformer registry state as JSON snapshot."""
        mat_datr_versio_rows = [
            {
                "id": r.version_tag_id,
                "stage": r.materials_datr_stage,
                "checksum_ops": r.checksum_ops_datr,
                "score": r.compute_version_tag_score_datr(),
            }
            for r in self._mat_datr_versio_registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "data_transformer", "entity": "VersionTag", "rows": mat_datr_versio_rows}, indent=2)
