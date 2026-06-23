"""Enterprise LMS Materials: API Integration Contract.

Domain Code: MAT | Module: materials.integration_contract
Implements versioned contract schemas, compatibility checks, and SLA bounds for StudyPacket, AssetChecksum, and SnippetBundle.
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

MAT_INTEGRATION_CONTRACT_VERSION = "2.6.6"
MAT_INTEGRATION_CONTRACT_SEED = 366
MAT_INTEGRATION_CONTRACT_STATES = ('UPLOADED', 'INDEXED', 'SHARED', 'DEPRECATED')
MAT_INTEGRATION_CONTRACT_METRICS = ('byte_size', 'checksum_ops', 'download_rate', 'version_num')


@dataclass
class MaterialsIntegrationContractDescriptor:
    """Typed descriptor for Materials StudyPacket (MAT)."""
    materials_uid: str = field(default_factory=lambda: f"MAT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "StudyPacket"
    lifecycle_state: str = "UPLOADED"
    byte_size: float = 0.41
    checksum_ops: float = 1.3
    download_rate: float = 16.0
    version_num: float = 1.4
    labels: List[str] = field(default_factory=lambda: ["materials", "mat", "integration_contract"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_mat(self) -> str:
        """Generate deterministic SHA-256 signature for StudyPacket."""
        raw_str = f"{self.materials_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.byte_size:.4f}|mat_integration_contract_366"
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

class MaterialsIntegrationContractService:
    """Specialized API Integration Contract controller for Materials (MAT)."""

    def __init__(self, capacity: int = 466):
        self.capacity = capacity
        self._materials_integration_contract_items: Dict[str, MaterialsIntegrationContractDescriptor] = {}
        self._materials_integration_contract_events: List[str] = []

    def register_study_packet_mat(self, item: MaterialsIntegrationContractDescriptor) -> MaterialsIntegrationContractDescriptor:
        """Register StudyPacket descriptor inside Materials integration_contract."""
        uid = item.materials_uid
        self._materials_integration_contract_items[uid] = item
        self._materials_integration_contract_events.append(f"MAT:INTEGRATION_CONTRACT:REG:{uid}")
        return item

    def summarize_asset_checksum_mat(self) -> Dict[str, Any]:
        """Summarize byte_size and checksum_ops across registered AssetChecksum records."""
        items = list(self._materials_integration_contract_items.values())
        if not items:
            return {"domain": "materials", "archetype": "integration_contract", "count": 0, "byte_size_avg": 0.0}
        avg_m0 = sum(getattr(it, "byte_size", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "checksum_ops", 0.0) for it in items) / len(items)
        return {
            "domain": "materials",
            "archetype": "integration_contract",
            "count": len(items),
            "byte_size_avg": round(avg_m0, 4),
            "checksum_ops_avg": round(avg_m1, 4),
        }

@dataclass
class MaterialsIntegrationContractStudyPacketRecord:
    """API Integration Contract record for StudyPacket in Materials (MAT)."""
    study_packet_id: str
    materials_inco_stage: str = "UPLOADED"
    byte_size_inco: float = 18.7
    mat_inco_study__tags: List[str] = field(default_factory=lambda: ["MAT", "inco", "study_packet"])
    mat_inco_study__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_study_packet_score_inco(self, weight: float = 1.26) -> float:
        """Evaluate inco weighted byte_size score for StudyPacket."""
        mat_inco_study__raw = (self.byte_size_inco * weight) + 1.7
        mat_inco_study__clamped = max(17.0, min(116.0, mat_inco_study__raw))
        return round(mat_inco_study__clamped, 4)

    def validate_study_packet_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify StudyPacket integration_contract invariants and byte_size bounds [17.0, 116.0]."""
        mat_inco_study__issues: List[str] = []
        if not self.study_packet_id:
            mat_inco_study__issues.append("MAT-inco-01: missing study_packet_id")
        if self.byte_size_inco < 17.0 or self.byte_size_inco > 116.0:
            mat_inco_study__issues.append(f"MAT-inco-01: byte_size={self.byte_size_inco} outside [17.0, 116.0]")
        if self.materials_inco_stage not in MAT_INTEGRATION_CONTRACT_STATES:
            mat_inco_study__issues.append(f"MAT-inco-01: invalid stage {self.materials_inco_stage}")
        return len(mat_inco_study__issues) == 0, mat_inco_study__issues


class MaterialsIntegrationContractStudyPacketProcessor:
    """API Integration Contract processor for StudyPacket within Materials (MAT)."""

    MAT_STUDY_PACKET_LIMIT = 116
    MAT_STUDY_PACKET_FACTOR = 1.26

    def __init__(self):
        self._mat_inco_study__registry: Dict[str, MaterialsIntegrationContractStudyPacketRecord] = {}
        self._mat_inco_study__audit: List[str] = []

    def upsert_study_packet_inco(self, rec_id: str, value: float, stage: str = "UPLOADED") -> MaterialsIntegrationContractStudyPacketRecord:
        """Create or update StudyPacket record with byte_size in integration_contract."""
        mat_inco_study__rec = MaterialsIntegrationContractStudyPacketRecord(
            study_packet_id=rec_id,
            materials_inco_stage=stage,
            byte_size_inco=float(value),
        )
        self._mat_inco_study__registry[rec_id] = mat_inco_study__rec
        self._mat_inco_study__audit.append(f"MAT:inco:StudyPacket:{rec_id}={value:.2f}")
        return mat_inco_study__rec

    def entropy_study_packet_buckets(self, mat_inco_study__points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for StudyPacket."""
        if not mat_inco_study__points:
            return {"entity": "StudyPacket", "mode": "entropy_inco", "entropy": 0.0, "bins": bins}
        mat_inco_study__lo, mat_inco_study__hi = min(mat_inco_study__points), max(mat_inco_study__points)
        mat_inco_study__span = (mat_inco_study__hi - mat_inco_study__lo) or 1.0
        mat_inco_study__hist = [0] * bins
        for mat_inco_study__p in mat_inco_study__points:
            mat_inco_study__bi = min(bins - 1, int(((mat_inco_study__p - mat_inco_study__lo) / mat_inco_study__span) * bins))
            mat_inco_study__hist[mat_inco_study__bi] += 1
        mat_inco_study__tot = float(len(mat_inco_study__points))
        mat_inco_study__ent = -sum((c / mat_inco_study__tot) * math.log2(c / mat_inco_study__tot) for c in mat_inco_study__hist if c > 0)
        return {
            "entity": "StudyPacket",
            "bins": mat_inco_study__hist,
            "entropy": round(mat_inco_study__ent, 4),
        }

    def filter_study_packet_above_inco(self, min_byte_size: float = 17.0) -> List[MaterialsIntegrationContractStudyPacketRecord]:
        """Return StudyPacket records in integration_contract where byte_size_inco >= threshold."""
        return [r for r in self._mat_inco_study__registry.values() if r.byte_size_inco >= min_byte_size]

    def export_study_packet_snapshot_inco(self) -> str:
        """Serialize StudyPacket integration_contract registry state as JSON snapshot."""
        mat_inco_study__rows = [
            {
                "id": r.study_packet_id,
                "stage": r.materials_inco_stage,
                "byte_size": r.byte_size_inco,
                "score": r.compute_study_packet_score_inco(),
            }
            for r in self._mat_inco_study__registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "integration_contract", "entity": "StudyPacket", "rows": mat_inco_study__rows}, indent=2)

@dataclass
class MaterialsIntegrationContractAssetChecksumRecord:
    """API Integration Contract record for AssetChecksum in Materials (MAT)."""
    asset_checksum_id: str
    materials_inco_stage: str = "INDEXED"
    checksum_ops_inco: float = 3.7
    mat_inco_asset__tags: List[str] = field(default_factory=lambda: ["MAT", "inco", "asset_checksum"])
    mat_inco_asset__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_asset_checksum_score_inco(self, weight: float = 1.43) -> float:
        """Evaluate inco weighted checksum_ops score for AssetChecksum."""
        mat_inco_asset__raw = (self.checksum_ops_inco * weight) + 0.7
        mat_inco_asset__clamped = max(3.0, min(145.0, mat_inco_asset__raw))
        return round(mat_inco_asset__clamped, 4)

    def validate_asset_checksum_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify AssetChecksum integration_contract invariants and checksum_ops bounds [3.0, 145.0]."""
        mat_inco_asset__issues: List[str] = []
        if not self.asset_checksum_id:
            mat_inco_asset__issues.append("MAT-inco-02: missing asset_checksum_id")
        if self.checksum_ops_inco < 3.0 or self.checksum_ops_inco > 145.0:
            mat_inco_asset__issues.append(f"MAT-inco-02: checksum_ops={self.checksum_ops_inco} outside [3.0, 145.0]")
        if self.materials_inco_stage not in MAT_INTEGRATION_CONTRACT_STATES:
            mat_inco_asset__issues.append(f"MAT-inco-02: invalid stage {self.materials_inco_stage}")
        return len(mat_inco_asset__issues) == 0, mat_inco_asset__issues


class MaterialsIntegrationContractAssetChecksumProcessor:
    """API Integration Contract processor for AssetChecksum within Materials (MAT)."""

    MAT_ASSET_CHECKSUM_LIMIT = 145
    MAT_ASSET_CHECKSUM_FACTOR = 1.43

    def __init__(self):
        self._mat_inco_asset__registry: Dict[str, MaterialsIntegrationContractAssetChecksumRecord] = {}
        self._mat_inco_asset__audit: List[str] = []

    def upsert_asset_checksum_inco(self, rec_id: str, value: float, stage: str = "INDEXED") -> MaterialsIntegrationContractAssetChecksumRecord:
        """Create or update AssetChecksum record with checksum_ops in integration_contract."""
        mat_inco_asset__rec = MaterialsIntegrationContractAssetChecksumRecord(
            asset_checksum_id=rec_id,
            materials_inco_stage=stage,
            checksum_ops_inco=float(value),
        )
        self._mat_inco_asset__registry[rec_id] = mat_inco_asset__rec
        self._mat_inco_asset__audit.append(f"MAT:inco:AssetChecksum:{rec_id}={value:.2f}")
        return mat_inco_asset__rec

    def evaluate_asset_checksum_cohort(self, mat_inco_asset__samples: List[float]) -> Dict[str, Any]:
        """Compute AssetChecksum cohort dispersion and z-score outlier count."""
        if not mat_inco_asset__samples:
            return {"entity": "AssetChecksum", "mode": "zscore_inco", "count": 0, "mean": 0.0, "outliers": 0}
        mat_inco_asset__scaled = [round((v * self.MAT_ASSET_CHECKSUM_FACTOR) + 0.7, 4) for v in mat_inco_asset__samples]
        mat_inco_asset__n = len(mat_inco_asset__scaled)
        mat_inco_asset__mean = sum(mat_inco_asset__scaled) / float(mat_inco_asset__n)
        mat_inco_asset__var = sum((x - mat_inco_asset__mean) ** 2 for x in mat_inco_asset__scaled) / float(mat_inco_asset__n)
        mat_inco_asset__std = math.sqrt(mat_inco_asset__var) or 1e-6
        mat_inco_asset__outliers = sum(1 for x in mat_inco_asset__scaled if abs(x - mat_inco_asset__mean) > 2.0 * mat_inco_asset__std)
        return {
            "entity": "AssetChecksum",
            "metric": "checksum_ops",
            "count": mat_inco_asset__n,
            "mean": round(mat_inco_asset__mean, 4),
            "std_dev": round(mat_inco_asset__std, 4),
            "outliers": mat_inco_asset__outliers,
        }

    def filter_asset_checksum_above_inco(self, min_checksum_ops: float = 6.5) -> List[MaterialsIntegrationContractAssetChecksumRecord]:
        """Return AssetChecksum records in integration_contract where checksum_ops_inco >= threshold."""
        return [r for r in self._mat_inco_asset__registry.values() if r.checksum_ops_inco >= min_checksum_ops]

    def export_asset_checksum_snapshot_inco(self) -> str:
        """Serialize AssetChecksum integration_contract registry state as JSON snapshot."""
        mat_inco_asset__rows = [
            {
                "id": r.asset_checksum_id,
                "stage": r.materials_inco_stage,
                "checksum_ops": r.checksum_ops_inco,
                "score": r.compute_asset_checksum_score_inco(),
            }
            for r in self._mat_inco_asset__registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "integration_contract", "entity": "AssetChecksum", "rows": mat_inco_asset__rows}, indent=2)

@dataclass
class MaterialsIntegrationContractSnippetBundleRecord:
    """API Integration Contract record for SnippetBundle in Materials (MAT)."""
    snippet_bundle_id: str
    materials_inco_stage: str = "SHARED"
    download_rate_inco: float = 18.4
    mat_inco_snippe_tags: List[str] = field(default_factory=lambda: ["MAT", "inco", "snippet_bundle"])
    mat_inco_snippe_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_snippet_bundle_score_inco(self, weight: float = 1.6) -> float:
        """Evaluate inco weighted download_rate score for SnippetBundle."""
        mat_inco_snippe_raw = (self.download_rate_inco * weight) + 4.4
        mat_inco_snippe_clamped = max(14.0, min(174.0, mat_inco_snippe_raw))
        return round(mat_inco_snippe_clamped, 4)

    def validate_snippet_bundle_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify SnippetBundle integration_contract invariants and download_rate bounds [14.0, 174.0]."""
        mat_inco_snippe_issues: List[str] = []
        if not self.snippet_bundle_id:
            mat_inco_snippe_issues.append("MAT-inco-03: missing snippet_bundle_id")
        if self.download_rate_inco < 14.0 or self.download_rate_inco > 174.0:
            mat_inco_snippe_issues.append(f"MAT-inco-03: download_rate={self.download_rate_inco} outside [14.0, 174.0]")
        if self.materials_inco_stage not in MAT_INTEGRATION_CONTRACT_STATES:
            mat_inco_snippe_issues.append(f"MAT-inco-03: invalid stage {self.materials_inco_stage}")
        return len(mat_inco_snippe_issues) == 0, mat_inco_snippe_issues


class MaterialsIntegrationContractSnippetBundleProcessor:
    """API Integration Contract processor for SnippetBundle within Materials (MAT)."""

    MAT_SNIPPET_BUNDLE_LIMIT = 174
    MAT_SNIPPET_BUNDLE_FACTOR = 1.6

    def __init__(self):
        self._mat_inco_snippe_registry: Dict[str, MaterialsIntegrationContractSnippetBundleRecord] = {}
        self._mat_inco_snippe_audit: List[str] = []

    def upsert_snippet_bundle_inco(self, rec_id: str, value: float, stage: str = "SHARED") -> MaterialsIntegrationContractSnippetBundleRecord:
        """Create or update SnippetBundle record with download_rate in integration_contract."""
        mat_inco_snippe_rec = MaterialsIntegrationContractSnippetBundleRecord(
            snippet_bundle_id=rec_id,
            materials_inco_stage=stage,
            download_rate_inco=float(value),
        )
        self._mat_inco_snippe_registry[rec_id] = mat_inco_snippe_rec
        self._mat_inco_snippe_audit.append(f"MAT:inco:SnippetBundle:{rec_id}={value:.2f}")
        return mat_inco_snippe_rec

    def smooth_snippet_bundle_series(self, mat_inco_snippe_series: List[float], alpha: float = 0.23) -> Dict[str, Any]:
        """Apply exponential smoothing over SnippetBundle download_rate time series."""
        if not mat_inco_snippe_series:
            return {"entity": "SnippetBundle", "mode": "ema_inco", "ema": 0.0, "slope": 0.0}
        mat_inco_snippe_ema = mat_inco_snippe_series[0] * self.MAT_SNIPPET_BUNDLE_FACTOR
        mat_inco_snippe_prev = mat_inco_snippe_ema
        for mat_inco_snippe_pt in mat_inco_snippe_series[1:]:
            mat_inco_snippe_prev = mat_inco_snippe_ema
            mat_inco_snippe_adj = (mat_inco_snippe_pt * self.MAT_SNIPPET_BUNDLE_FACTOR) + 4.4
            mat_inco_snippe_ema = (alpha * mat_inco_snippe_adj) + ((1.0 - alpha) * mat_inco_snippe_ema)
        return {
            "entity": "SnippetBundle",
            "metric": "download_rate",
            "ema": round(mat_inco_snippe_ema, 4),
            "slope": round(mat_inco_snippe_ema - mat_inco_snippe_prev, 4),
        }

    def filter_snippet_bundle_above_inco(self, min_download_rate: float = 21.0) -> List[MaterialsIntegrationContractSnippetBundleRecord]:
        """Return SnippetBundle records in integration_contract where download_rate_inco >= threshold."""
        return [r for r in self._mat_inco_snippe_registry.values() if r.download_rate_inco >= min_download_rate]

    def export_snippet_bundle_snapshot_inco(self) -> str:
        """Serialize SnippetBundle integration_contract registry state as JSON snapshot."""
        mat_inco_snippe_rows = [
            {
                "id": r.snippet_bundle_id,
                "stage": r.materials_inco_stage,
                "download_rate": r.download_rate_inco,
                "score": r.compute_snippet_bundle_score_inco(),
            }
            for r in self._mat_inco_snippe_registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "integration_contract", "entity": "SnippetBundle", "rows": mat_inco_snippe_rows}, indent=2)

@dataclass
class MaterialsIntegrationContractSlideDeckRecord:
    """API Integration Contract record for SlideDeck in Materials (MAT)."""
    slide_deck_id: str
    materials_inco_stage: str = "DEPRECATED"
    version_num_inco: float = 28.4
    mat_inco_slide__tags: List[str] = field(default_factory=lambda: ["MAT", "inco", "slide_deck"])
    mat_inco_slide__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_slide_deck_score_inco(self, weight: float = 1.77) -> float:
        """Evaluate inco weighted version_num score for SlideDeck."""
        mat_inco_slide__raw = (self.version_num_inco * weight) + 3.4
        mat_inco_slide__clamped = max(25.0, min(53.0, mat_inco_slide__raw))
        return round(mat_inco_slide__clamped, 4)

    def validate_slide_deck_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify SlideDeck integration_contract invariants and version_num bounds [25.0, 53.0]."""
        mat_inco_slide__issues: List[str] = []
        if not self.slide_deck_id:
            mat_inco_slide__issues.append("MAT-inco-04: missing slide_deck_id")
        if self.version_num_inco < 25.0 or self.version_num_inco > 53.0:
            mat_inco_slide__issues.append(f"MAT-inco-04: version_num={self.version_num_inco} outside [25.0, 53.0]")
        if self.materials_inco_stage not in MAT_INTEGRATION_CONTRACT_STATES:
            mat_inco_slide__issues.append(f"MAT-inco-04: invalid stage {self.materials_inco_stage}")
        return len(mat_inco_slide__issues) == 0, mat_inco_slide__issues


class MaterialsIntegrationContractSlideDeckProcessor:
    """API Integration Contract processor for SlideDeck within Materials (MAT)."""

    MAT_SLIDE_DECK_LIMIT = 53
    MAT_SLIDE_DECK_FACTOR = 1.77

    def __init__(self):
        self._mat_inco_slide__registry: Dict[str, MaterialsIntegrationContractSlideDeckRecord] = {}
        self._mat_inco_slide__audit: List[str] = []

    def upsert_slide_deck_inco(self, rec_id: str, value: float, stage: str = "DEPRECATED") -> MaterialsIntegrationContractSlideDeckRecord:
        """Create or update SlideDeck record with version_num in integration_contract."""
        mat_inco_slide__rec = MaterialsIntegrationContractSlideDeckRecord(
            slide_deck_id=rec_id,
            materials_inco_stage=stage,
            version_num_inco=float(value),
        )
        self._mat_inco_slide__registry[rec_id] = mat_inco_slide__rec
        self._mat_inco_slide__audit.append(f"MAT:inco:SlideDeck:{rec_id}={value:.2f}")
        return mat_inco_slide__rec

    def quantiles_slide_deck_band(self, mat_inco_slide__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for SlideDeck version_num."""
        if not mat_inco_slide__values:
            return {"entity": "SlideDeck", "mode": "quantile_inco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        mat_inco_slide__sorted = sorted(round(v * self.MAT_SLIDE_DECK_FACTOR + 3.4, 4) for v in mat_inco_slide__values)
        mat_inco_slide__k = len(mat_inco_slide__sorted) - 1
        mat_inco_slide__p25 = mat_inco_slide__sorted[int(0.25 * mat_inco_slide__k)]
        mat_inco_slide__p50 = mat_inco_slide__sorted[int(0.50 * mat_inco_slide__k)]
        mat_inco_slide__p90 = mat_inco_slide__sorted[int(0.90 * mat_inco_slide__k)]
        return {
            "entity": "SlideDeck",
            "metric": "version_num",
            "p25": mat_inco_slide__p25,
            "p50": mat_inco_slide__p50,
            "p90": mat_inco_slide__p90,
        }

    def filter_slide_deck_above_inco(self, min_version_num: float = 35.5) -> List[MaterialsIntegrationContractSlideDeckRecord]:
        """Return SlideDeck records in integration_contract where version_num_inco >= threshold."""
        return [r for r in self._mat_inco_slide__registry.values() if r.version_num_inco >= min_version_num]

    def export_slide_deck_snapshot_inco(self) -> str:
        """Serialize SlideDeck integration_contract registry state as JSON snapshot."""
        mat_inco_slide__rows = [
            {
                "id": r.slide_deck_id,
                "stage": r.materials_inco_stage,
                "version_num": r.version_num_inco,
                "score": r.compute_slide_deck_score_inco(),
            }
            for r in self._mat_inco_slide__registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "integration_contract", "entity": "SlideDeck", "rows": mat_inco_slide__rows}, indent=2)

@dataclass
class MaterialsIntegrationContractDownloadQuotaRecord:
    """API Integration Contract record for DownloadQuota in Materials (MAT)."""
    download_quota_id: str
    materials_inco_stage: str = "UPLOADED"
    byte_size_inco: float = 13.4
    mat_inco_downlo_tags: List[str] = field(default_factory=lambda: ["MAT", "inco", "download_quota"])
    mat_inco_downlo_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_download_quota_score_inco(self, weight: float = 1.09) -> float:
        """Evaluate inco weighted byte_size score for DownloadQuota."""
        mat_inco_downlo_raw = (self.byte_size_inco * weight) + 2.4
        mat_inco_downlo_clamped = max(11.0, min(82.0, mat_inco_downlo_raw))
        return round(mat_inco_downlo_clamped, 4)

    def validate_download_quota_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify DownloadQuota integration_contract invariants and byte_size bounds [11.0, 82.0]."""
        mat_inco_downlo_issues: List[str] = []
        if not self.download_quota_id:
            mat_inco_downlo_issues.append("MAT-inco-05: missing download_quota_id")
        if self.byte_size_inco < 11.0 or self.byte_size_inco > 82.0:
            mat_inco_downlo_issues.append(f"MAT-inco-05: byte_size={self.byte_size_inco} outside [11.0, 82.0]")
        if self.materials_inco_stage not in MAT_INTEGRATION_CONTRACT_STATES:
            mat_inco_downlo_issues.append(f"MAT-inco-05: invalid stage {self.materials_inco_stage}")
        return len(mat_inco_downlo_issues) == 0, mat_inco_downlo_issues


class MaterialsIntegrationContractDownloadQuotaProcessor:
    """API Integration Contract processor for DownloadQuota within Materials (MAT)."""

    MAT_DOWNLOAD_QUOTA_LIMIT = 82
    MAT_DOWNLOAD_QUOTA_FACTOR = 1.09

    def __init__(self):
        self._mat_inco_downlo_registry: Dict[str, MaterialsIntegrationContractDownloadQuotaRecord] = {}
        self._mat_inco_downlo_audit: List[str] = []

    def upsert_download_quota_inco(self, rec_id: str, value: float, stage: str = "UPLOADED") -> MaterialsIntegrationContractDownloadQuotaRecord:
        """Create or update DownloadQuota record with byte_size in integration_contract."""
        mat_inco_downlo_rec = MaterialsIntegrationContractDownloadQuotaRecord(
            download_quota_id=rec_id,
            materials_inco_stage=stage,
            byte_size_inco=float(value),
        )
        self._mat_inco_downlo_registry[rec_id] = mat_inco_downlo_rec
        self._mat_inco_downlo_audit.append(f"MAT:inco:DownloadQuota:{rec_id}={value:.2f}")
        return mat_inco_downlo_rec

    def audit_download_quota_drift(self, mat_inco_downlo_obs: List[float]) -> Dict[str, Any]:
        """Evaluate DownloadQuota threshold drift and integrity digest."""
        mat_inco_downlo_breaches = [x for x in mat_inco_downlo_obs if x < 11.0 or x > 82.0]
        mat_inco_downlo_digest_src = f"MAT:inco:DownloadQuota:{len(mat_inco_downlo_obs)}:{len(mat_inco_downlo_breaches)}"
        mat_inco_downlo_digest = hashlib.sha256(mat_inco_downlo_digest_src.encode("utf-8")).hexdigest()[:16]
        mat_inco_downlo_ratio = round(len(mat_inco_downlo_breaches) / float(len(mat_inco_downlo_obs)), 4) if mat_inco_downlo_obs else 0.0
        return {
            "entity": "DownloadQuota",
            "total": len(mat_inco_downlo_obs),
            "breaches": len(mat_inco_downlo_breaches),
            "breach_ratio": mat_inco_downlo_ratio,
            "digest": mat_inco_downlo_digest,
        }

    def filter_download_quota_above_inco(self, min_byte_size: float = 25.0) -> List[MaterialsIntegrationContractDownloadQuotaRecord]:
        """Return DownloadQuota records in integration_contract where byte_size_inco >= threshold."""
        return [r for r in self._mat_inco_downlo_registry.values() if r.byte_size_inco >= min_byte_size]

    def export_download_quota_snapshot_inco(self) -> str:
        """Serialize DownloadQuota integration_contract registry state as JSON snapshot."""
        mat_inco_downlo_rows = [
            {
                "id": r.download_quota_id,
                "stage": r.materials_inco_stage,
                "byte_size": r.byte_size_inco,
                "score": r.compute_download_quota_score_inco(),
            }
            for r in self._mat_inco_downlo_registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "integration_contract", "entity": "DownloadQuota", "rows": mat_inco_downlo_rows}, indent=2)

@dataclass
class MaterialsIntegrationContractVersionTagRecord:
    """API Integration Contract record for VersionTag in Materials (MAT)."""
    version_tag_id: str
    materials_inco_stage: str = "INDEXED"
    checksum_ops_inco: float = 23.4
    mat_inco_versio_tags: List[str] = field(default_factory=lambda: ["MAT", "inco", "version_tag"])
    mat_inco_versio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_version_tag_score_inco(self, weight: float = 1.26) -> float:
        """Evaluate inco weighted checksum_ops score for VersionTag."""
        mat_inco_versio_raw = (self.checksum_ops_inco * weight) + 1.4
        mat_inco_versio_clamped = max(22.0, min(111.0, mat_inco_versio_raw))
        return round(mat_inco_versio_clamped, 4)

    def validate_version_tag_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify VersionTag integration_contract invariants and checksum_ops bounds [22.0, 111.0]."""
        mat_inco_versio_issues: List[str] = []
        if not self.version_tag_id:
            mat_inco_versio_issues.append("MAT-inco-06: missing version_tag_id")
        if self.checksum_ops_inco < 22.0 or self.checksum_ops_inco > 111.0:
            mat_inco_versio_issues.append(f"MAT-inco-06: checksum_ops={self.checksum_ops_inco} outside [22.0, 111.0]")
        if self.materials_inco_stage not in MAT_INTEGRATION_CONTRACT_STATES:
            mat_inco_versio_issues.append(f"MAT-inco-06: invalid stage {self.materials_inco_stage}")
        return len(mat_inco_versio_issues) == 0, mat_inco_versio_issues


class MaterialsIntegrationContractVersionTagProcessor:
    """API Integration Contract processor for VersionTag within Materials (MAT)."""

    MAT_VERSION_TAG_LIMIT = 111
    MAT_VERSION_TAG_FACTOR = 1.26

    def __init__(self):
        self._mat_inco_versio_registry: Dict[str, MaterialsIntegrationContractVersionTagRecord] = {}
        self._mat_inco_versio_audit: List[str] = []

    def upsert_version_tag_inco(self, rec_id: str, value: float, stage: str = "INDEXED") -> MaterialsIntegrationContractVersionTagRecord:
        """Create or update VersionTag record with checksum_ops in integration_contract."""
        mat_inco_versio_rec = MaterialsIntegrationContractVersionTagRecord(
            version_tag_id=rec_id,
            materials_inco_stage=stage,
            checksum_ops_inco=float(value),
        )
        self._mat_inco_versio_registry[rec_id] = mat_inco_versio_rec
        self._mat_inco_versio_audit.append(f"MAT:inco:VersionTag:{rec_id}={value:.2f}")
        return mat_inco_versio_rec

    def entropy_version_tag_buckets(self, mat_inco_versio_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for VersionTag."""
        if not mat_inco_versio_points:
            return {"entity": "VersionTag", "mode": "entropy_inco", "entropy": 0.0, "bins": bins}
        mat_inco_versio_lo, mat_inco_versio_hi = min(mat_inco_versio_points), max(mat_inco_versio_points)
        mat_inco_versio_span = (mat_inco_versio_hi - mat_inco_versio_lo) or 1.0
        mat_inco_versio_hist = [0] * bins
        for mat_inco_versio_p in mat_inco_versio_points:
            mat_inco_versio_bi = min(bins - 1, int(((mat_inco_versio_p - mat_inco_versio_lo) / mat_inco_versio_span) * bins))
            mat_inco_versio_hist[mat_inco_versio_bi] += 1
        mat_inco_versio_tot = float(len(mat_inco_versio_points))
        mat_inco_versio_ent = -sum((c / mat_inco_versio_tot) * math.log2(c / mat_inco_versio_tot) for c in mat_inco_versio_hist if c > 0)
        return {
            "entity": "VersionTag",
            "bins": mat_inco_versio_hist,
            "entropy": round(mat_inco_versio_ent, 4),
        }

    def filter_version_tag_above_inco(self, min_checksum_ops: float = 39.5) -> List[MaterialsIntegrationContractVersionTagRecord]:
        """Return VersionTag records in integration_contract where checksum_ops_inco >= threshold."""
        return [r for r in self._mat_inco_versio_registry.values() if r.checksum_ops_inco >= min_checksum_ops]

    def export_version_tag_snapshot_inco(self) -> str:
        """Serialize VersionTag integration_contract registry state as JSON snapshot."""
        mat_inco_versio_rows = [
            {
                "id": r.version_tag_id,
                "stage": r.materials_inco_stage,
                "checksum_ops": r.checksum_ops_inco,
                "score": r.compute_version_tag_score_inco(),
            }
            for r in self._mat_inco_versio_registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "integration_contract", "entity": "VersionTag", "rows": mat_inco_versio_rows}, indent=2)
