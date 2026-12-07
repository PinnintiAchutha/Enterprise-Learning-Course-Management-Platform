"""Enterprise LMS Materials: Institutional Policy Evaluator.

Domain Code: MAT | Module: materials.policy_evaluator
Implements rule-tree evaluation, compliance scoring, and exemption handling for StudyPacket, AssetChecksum, and SnippetBundle.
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

MAT_POLICY_EVALUATOR_VERSION = "2.6.0"
MAT_POLICY_EVALUATOR_SEED = 310
MAT_POLICY_EVALUATOR_STATES = ('UPLOADED', 'INDEXED', 'SHARED', 'DEPRECATED')
MAT_POLICY_EVALUATOR_METRICS = ('byte_size', 'checksum_ops', 'download_rate', 'version_num')


@dataclass
class MaterialsPolicyEvaluatorDescriptor:
    """Typed descriptor for Materials StudyPacket (MAT)."""
    materials_uid: str = field(default_factory=lambda: f"MAT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "StudyPacket"
    lifecycle_state: str = "UPLOADED"
    byte_size: float = 0.35
    checksum_ops: float = 1.5
    download_rate: float = 50.0
    version_num: float = 0.9
    labels: List[str] = field(default_factory=lambda: ["materials", "mat", "policy_evaluator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_mat(self) -> str:
        """Generate deterministic SHA-256 signature for StudyPacket."""
        raw_str = f"{self.materials_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.byte_size:.4f}|mat_policy_evaluator_310"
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

class MaterialsPolicyEvaluatorService:
    """Specialized Institutional Policy Evaluator controller for Materials (MAT)."""

    def __init__(self, capacity: int = 410):
        self.capacity = capacity
        self._materials_policy_evaluator_items: Dict[str, MaterialsPolicyEvaluatorDescriptor] = {}
        self._materials_policy_evaluator_events: List[str] = []

    def register_study_packet_mat(self, item: MaterialsPolicyEvaluatorDescriptor) -> MaterialsPolicyEvaluatorDescriptor:
        """Register StudyPacket descriptor inside Materials policy_evaluator."""
        uid = item.materials_uid
        self._materials_policy_evaluator_items[uid] = item
        self._materials_policy_evaluator_events.append(f"MAT:POLICY_EVALUATOR:REG:{uid}")
        return item

    def summarize_asset_checksum_mat(self) -> Dict[str, Any]:
        """Summarize byte_size and checksum_ops across registered AssetChecksum records."""
        items = list(self._materials_policy_evaluator_items.values())
        if not items:
            return {"domain": "materials", "archetype": "policy_evaluator", "count": 0, "byte_size_avg": 0.0}
        avg_m0 = sum(getattr(it, "byte_size", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "checksum_ops", 0.0) for it in items) / len(items)
        return {
            "domain": "materials",
            "archetype": "policy_evaluator",
            "count": len(items),
            "byte_size_avg": round(avg_m0, 4),
            "checksum_ops_avg": round(avg_m1, 4),
        }

@dataclass
class MaterialsPolicyEvaluatorStudyPacketRecord:
    """Institutional Policy Evaluator record for StudyPacket in Materials (MAT)."""
    study_packet_id: str
    materials_poev_stage: str = "UPLOADED"
    byte_size_poev: float = 14.7
    mat_poev_study__tags: List[str] = field(default_factory=lambda: ["MAT", "poev", "study_packet"])
    mat_poev_study__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_study_packet_score_poev(self, weight: float = 1.55) -> float:
        """Evaluate poev weighted byte_size score for StudyPacket."""
        mat_poev_study__raw = (self.byte_size_poev * weight) + 3.7
        mat_poev_study__clamped = max(11.0, min(60.0, mat_poev_study__raw))
        return round(mat_poev_study__clamped, 4)

    def validate_study_packet_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify StudyPacket policy_evaluator invariants and byte_size bounds [11.0, 60.0]."""
        mat_poev_study__issues: List[str] = []
        if not self.study_packet_id:
            mat_poev_study__issues.append("MAT-poev-01: missing study_packet_id")
        if self.byte_size_poev < 11.0 or self.byte_size_poev > 60.0:
            mat_poev_study__issues.append(f"MAT-poev-01: byte_size={self.byte_size_poev} outside [11.0, 60.0]")
        if self.materials_poev_stage not in MAT_POLICY_EVALUATOR_STATES:
            mat_poev_study__issues.append(f"MAT-poev-01: invalid stage {self.materials_poev_stage}")
        return len(mat_poev_study__issues) == 0, mat_poev_study__issues


class MaterialsPolicyEvaluatorStudyPacketProcessor:
    """Institutional Policy Evaluator processor for StudyPacket within Materials (MAT)."""

    MAT_STUDY_PACKET_LIMIT = 60
    MAT_STUDY_PACKET_FACTOR = 1.55

    def __init__(self):
        self._mat_poev_study__registry: Dict[str, MaterialsPolicyEvaluatorStudyPacketRecord] = {}
        self._mat_poev_study__audit: List[str] = []

    def upsert_study_packet_poev(self, rec_id: str, value: float, stage: str = "UPLOADED") -> MaterialsPolicyEvaluatorStudyPacketRecord:
        """Create or update StudyPacket record with byte_size in policy_evaluator."""
        mat_poev_study__rec = MaterialsPolicyEvaluatorStudyPacketRecord(
            study_packet_id=rec_id,
            materials_poev_stage=stage,
            byte_size_poev=float(value),
        )
        self._mat_poev_study__registry[rec_id] = mat_poev_study__rec
        self._mat_poev_study__audit.append(f"MAT:poev:StudyPacket:{rec_id}={value:.2f}")
        return mat_poev_study__rec

    def smooth_study_packet_series(self, mat_poev_study__series: List[float], alpha: float = 0.25) -> Dict[str, Any]:
        """Apply exponential smoothing over StudyPacket byte_size time series."""
        if not mat_poev_study__series:
            return {"entity": "StudyPacket", "mode": "ema_poev", "ema": 0.0, "slope": 0.0}
        mat_poev_study__ema = mat_poev_study__series[0] * self.MAT_STUDY_PACKET_FACTOR
        mat_poev_study__prev = mat_poev_study__ema
        for mat_poev_study__pt in mat_poev_study__series[1:]:
            mat_poev_study__prev = mat_poev_study__ema
            mat_poev_study__adj = (mat_poev_study__pt * self.MAT_STUDY_PACKET_FACTOR) + 3.7
            mat_poev_study__ema = (alpha * mat_poev_study__adj) + ((1.0 - alpha) * mat_poev_study__ema)
        return {
            "entity": "StudyPacket",
            "metric": "byte_size",
            "ema": round(mat_poev_study__ema, 4),
            "slope": round(mat_poev_study__ema - mat_poev_study__prev, 4),
        }

    def filter_study_packet_above_poev(self, min_byte_size: float = 11.0) -> List[MaterialsPolicyEvaluatorStudyPacketRecord]:
        """Return StudyPacket records in policy_evaluator where byte_size_poev >= threshold."""
        return [r for r in self._mat_poev_study__registry.values() if r.byte_size_poev >= min_byte_size]

    def export_study_packet_snapshot_poev(self) -> str:
        """Serialize StudyPacket policy_evaluator registry state as JSON snapshot."""
        mat_poev_study__rows = [
            {
                "id": r.study_packet_id,
                "stage": r.materials_poev_stage,
                "byte_size": r.byte_size_poev,
                "score": r.compute_study_packet_score_poev(),
            }
            for r in self._mat_poev_study__registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "policy_evaluator", "entity": "StudyPacket", "rows": mat_poev_study__rows}, indent=2)

@dataclass
class MaterialsPolicyEvaluatorAssetChecksumRecord:
    """Institutional Policy Evaluator record for AssetChecksum in Materials (MAT)."""
    asset_checksum_id: str
    materials_poev_stage: str = "INDEXED"
    checksum_ops_poev: float = 23.8
    mat_poev_asset__tags: List[str] = field(default_factory=lambda: ["MAT", "poev", "asset_checksum"])
    mat_poev_asset__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_asset_checksum_score_poev(self, weight: float = 1.72) -> float:
        """Evaluate poev weighted checksum_ops score for AssetChecksum."""
        mat_poev_asset__raw = (self.checksum_ops_poev * weight) + 1.8
        mat_poev_asset__clamped = max(22.0, min(89.0, mat_poev_asset__raw))
        return round(mat_poev_asset__clamped, 4)

    def validate_asset_checksum_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify AssetChecksum policy_evaluator invariants and checksum_ops bounds [22.0, 89.0]."""
        mat_poev_asset__issues: List[str] = []
        if not self.asset_checksum_id:
            mat_poev_asset__issues.append("MAT-poev-02: missing asset_checksum_id")
        if self.checksum_ops_poev < 22.0 or self.checksum_ops_poev > 89.0:
            mat_poev_asset__issues.append(f"MAT-poev-02: checksum_ops={self.checksum_ops_poev} outside [22.0, 89.0]")
        if self.materials_poev_stage not in MAT_POLICY_EVALUATOR_STATES:
            mat_poev_asset__issues.append(f"MAT-poev-02: invalid stage {self.materials_poev_stage}")
        return len(mat_poev_asset__issues) == 0, mat_poev_asset__issues


class MaterialsPolicyEvaluatorAssetChecksumProcessor:
    """Institutional Policy Evaluator processor for AssetChecksum within Materials (MAT)."""

    MAT_ASSET_CHECKSUM_LIMIT = 89
    MAT_ASSET_CHECKSUM_FACTOR = 1.72

    def __init__(self):
        self._mat_poev_asset__registry: Dict[str, MaterialsPolicyEvaluatorAssetChecksumRecord] = {}
        self._mat_poev_asset__audit: List[str] = []

    def upsert_asset_checksum_poev(self, rec_id: str, value: float, stage: str = "INDEXED") -> MaterialsPolicyEvaluatorAssetChecksumRecord:
        """Create or update AssetChecksum record with checksum_ops in policy_evaluator."""
        mat_poev_asset__rec = MaterialsPolicyEvaluatorAssetChecksumRecord(
            asset_checksum_id=rec_id,
            materials_poev_stage=stage,
            checksum_ops_poev=float(value),
        )
        self._mat_poev_asset__registry[rec_id] = mat_poev_asset__rec
        self._mat_poev_asset__audit.append(f"MAT:poev:AssetChecksum:{rec_id}={value:.2f}")
        return mat_poev_asset__rec

    def quantiles_asset_checksum_band(self, mat_poev_asset__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for AssetChecksum checksum_ops."""
        if not mat_poev_asset__values:
            return {"entity": "AssetChecksum", "mode": "quantile_poev", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        mat_poev_asset__sorted = sorted(round(v * self.MAT_ASSET_CHECKSUM_FACTOR + 1.8, 4) for v in mat_poev_asset__values)
        mat_poev_asset__k = len(mat_poev_asset__sorted) - 1
        mat_poev_asset__p25 = mat_poev_asset__sorted[int(0.25 * mat_poev_asset__k)]
        mat_poev_asset__p50 = mat_poev_asset__sorted[int(0.50 * mat_poev_asset__k)]
        mat_poev_asset__p90 = mat_poev_asset__sorted[int(0.90 * mat_poev_asset__k)]
        return {
            "entity": "AssetChecksum",
            "metric": "checksum_ops",
            "p25": mat_poev_asset__p25,
            "p50": mat_poev_asset__p50,
            "p90": mat_poev_asset__p90,
        }

    def filter_asset_checksum_above_poev(self, min_checksum_ops: float = 25.5) -> List[MaterialsPolicyEvaluatorAssetChecksumRecord]:
        """Return AssetChecksum records in policy_evaluator where checksum_ops_poev >= threshold."""
        return [r for r in self._mat_poev_asset__registry.values() if r.checksum_ops_poev >= min_checksum_ops]

    def export_asset_checksum_snapshot_poev(self) -> str:
        """Serialize AssetChecksum policy_evaluator registry state as JSON snapshot."""
        mat_poev_asset__rows = [
            {
                "id": r.asset_checksum_id,
                "stage": r.materials_poev_stage,
                "checksum_ops": r.checksum_ops_poev,
                "score": r.compute_asset_checksum_score_poev(),
            }
            for r in self._mat_poev_asset__registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "policy_evaluator", "entity": "AssetChecksum", "rows": mat_poev_asset__rows}, indent=2)

@dataclass
class MaterialsPolicyEvaluatorSnippetBundleRecord:
    """Institutional Policy Evaluator record for SnippetBundle in Materials (MAT)."""
    snippet_bundle_id: str
    materials_poev_stage: str = "SHARED"
    download_rate_poev: float = 12.6
    mat_poev_snippe_tags: List[str] = field(default_factory=lambda: ["MAT", "poev", "snippet_bundle"])
    mat_poev_snippe_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_snippet_bundle_score_poev(self, weight: float = 1.04) -> float:
        """Evaluate poev weighted download_rate score for SnippetBundle."""
        mat_poev_snippe_raw = (self.download_rate_poev * weight) + 4.6
        mat_poev_snippe_clamped = max(8.0, min(118.0, mat_poev_snippe_raw))
        return round(mat_poev_snippe_clamped, 4)

    def validate_snippet_bundle_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify SnippetBundle policy_evaluator invariants and download_rate bounds [8.0, 118.0]."""
        mat_poev_snippe_issues: List[str] = []
        if not self.snippet_bundle_id:
            mat_poev_snippe_issues.append("MAT-poev-03: missing snippet_bundle_id")
        if self.download_rate_poev < 8.0 or self.download_rate_poev > 118.0:
            mat_poev_snippe_issues.append(f"MAT-poev-03: download_rate={self.download_rate_poev} outside [8.0, 118.0]")
        if self.materials_poev_stage not in MAT_POLICY_EVALUATOR_STATES:
            mat_poev_snippe_issues.append(f"MAT-poev-03: invalid stage {self.materials_poev_stage}")
        return len(mat_poev_snippe_issues) == 0, mat_poev_snippe_issues


class MaterialsPolicyEvaluatorSnippetBundleProcessor:
    """Institutional Policy Evaluator processor for SnippetBundle within Materials (MAT)."""

    MAT_SNIPPET_BUNDLE_LIMIT = 118
    MAT_SNIPPET_BUNDLE_FACTOR = 1.04

    def __init__(self):
        self._mat_poev_snippe_registry: Dict[str, MaterialsPolicyEvaluatorSnippetBundleRecord] = {}
        self._mat_poev_snippe_audit: List[str] = []

    def upsert_snippet_bundle_poev(self, rec_id: str, value: float, stage: str = "SHARED") -> MaterialsPolicyEvaluatorSnippetBundleRecord:
        """Create or update SnippetBundle record with download_rate in policy_evaluator."""
        mat_poev_snippe_rec = MaterialsPolicyEvaluatorSnippetBundleRecord(
            snippet_bundle_id=rec_id,
            materials_poev_stage=stage,
            download_rate_poev=float(value),
        )
        self._mat_poev_snippe_registry[rec_id] = mat_poev_snippe_rec
        self._mat_poev_snippe_audit.append(f"MAT:poev:SnippetBundle:{rec_id}={value:.2f}")
        return mat_poev_snippe_rec

    def audit_snippet_bundle_drift(self, mat_poev_snippe_obs: List[float]) -> Dict[str, Any]:
        """Evaluate SnippetBundle threshold drift and integrity digest."""
        mat_poev_snippe_breaches = [x for x in mat_poev_snippe_obs if x < 8.0 or x > 118.0]
        mat_poev_snippe_digest_src = f"MAT:poev:SnippetBundle:{len(mat_poev_snippe_obs)}:{len(mat_poev_snippe_breaches)}"
        mat_poev_snippe_digest = hashlib.sha256(mat_poev_snippe_digest_src.encode("utf-8")).hexdigest()[:16]
        mat_poev_snippe_ratio = round(len(mat_poev_snippe_breaches) / float(len(mat_poev_snippe_obs)), 4) if mat_poev_snippe_obs else 0.0
        return {
            "entity": "SnippetBundle",
            "total": len(mat_poev_snippe_obs),
            "breaches": len(mat_poev_snippe_breaches),
            "breach_ratio": mat_poev_snippe_ratio,
            "digest": mat_poev_snippe_digest,
        }

    def filter_snippet_bundle_above_poev(self, min_download_rate: float = 15.0) -> List[MaterialsPolicyEvaluatorSnippetBundleRecord]:
        """Return SnippetBundle records in policy_evaluator where download_rate_poev >= threshold."""
        return [r for r in self._mat_poev_snippe_registry.values() if r.download_rate_poev >= min_download_rate]

    def export_snippet_bundle_snapshot_poev(self) -> str:
        """Serialize SnippetBundle policy_evaluator registry state as JSON snapshot."""
        mat_poev_snippe_rows = [
            {
                "id": r.snippet_bundle_id,
                "stage": r.materials_poev_stage,
                "download_rate": r.download_rate_poev,
                "score": r.compute_snippet_bundle_score_poev(),
            }
            for r in self._mat_poev_snippe_registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "policy_evaluator", "entity": "SnippetBundle", "rows": mat_poev_snippe_rows}, indent=2)

@dataclass
class MaterialsPolicyEvaluatorSlideDeckRecord:
    """Institutional Policy Evaluator record for SlideDeck in Materials (MAT)."""
    slide_deck_id: str
    materials_poev_stage: str = "DEPRECATED"
    version_num_poev: float = 21.7
    mat_poev_slide__tags: List[str] = field(default_factory=lambda: ["MAT", "poev", "slide_deck"])
    mat_poev_slide__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_slide_deck_score_poev(self, weight: float = 1.21) -> float:
        """Evaluate poev weighted version_num score for SlideDeck."""
        mat_poev_slide__raw = (self.version_num_poev * weight) + 2.7
        mat_poev_slide__clamped = max(19.0, min(147.0, mat_poev_slide__raw))
        return round(mat_poev_slide__clamped, 4)

    def validate_slide_deck_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify SlideDeck policy_evaluator invariants and version_num bounds [19.0, 147.0]."""
        mat_poev_slide__issues: List[str] = []
        if not self.slide_deck_id:
            mat_poev_slide__issues.append("MAT-poev-04: missing slide_deck_id")
        if self.version_num_poev < 19.0 or self.version_num_poev > 147.0:
            mat_poev_slide__issues.append(f"MAT-poev-04: version_num={self.version_num_poev} outside [19.0, 147.0]")
        if self.materials_poev_stage not in MAT_POLICY_EVALUATOR_STATES:
            mat_poev_slide__issues.append(f"MAT-poev-04: invalid stage {self.materials_poev_stage}")
        return len(mat_poev_slide__issues) == 0, mat_poev_slide__issues


class MaterialsPolicyEvaluatorSlideDeckProcessor:
    """Institutional Policy Evaluator processor for SlideDeck within Materials (MAT)."""

    MAT_SLIDE_DECK_LIMIT = 147
    MAT_SLIDE_DECK_FACTOR = 1.21

    def __init__(self):
        self._mat_poev_slide__registry: Dict[str, MaterialsPolicyEvaluatorSlideDeckRecord] = {}
        self._mat_poev_slide__audit: List[str] = []

    def upsert_slide_deck_poev(self, rec_id: str, value: float, stage: str = "DEPRECATED") -> MaterialsPolicyEvaluatorSlideDeckRecord:
        """Create or update SlideDeck record with version_num in policy_evaluator."""
        mat_poev_slide__rec = MaterialsPolicyEvaluatorSlideDeckRecord(
            slide_deck_id=rec_id,
            materials_poev_stage=stage,
            version_num_poev=float(value),
        )
        self._mat_poev_slide__registry[rec_id] = mat_poev_slide__rec
        self._mat_poev_slide__audit.append(f"MAT:poev:SlideDeck:{rec_id}={value:.2f}")
        return mat_poev_slide__rec

    def entropy_slide_deck_buckets(self, mat_poev_slide__points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for SlideDeck."""
        if not mat_poev_slide__points:
            return {"entity": "SlideDeck", "mode": "entropy_poev", "entropy": 0.0, "bins": bins}
        mat_poev_slide__lo, mat_poev_slide__hi = min(mat_poev_slide__points), max(mat_poev_slide__points)
        mat_poev_slide__span = (mat_poev_slide__hi - mat_poev_slide__lo) or 1.0
        mat_poev_slide__hist = [0] * bins
        for mat_poev_slide__p in mat_poev_slide__points:
            mat_poev_slide__bi = min(bins - 1, int(((mat_poev_slide__p - mat_poev_slide__lo) / mat_poev_slide__span) * bins))
            mat_poev_slide__hist[mat_poev_slide__bi] += 1
        mat_poev_slide__tot = float(len(mat_poev_slide__points))
        mat_poev_slide__ent = -sum((c / mat_poev_slide__tot) * math.log2(c / mat_poev_slide__tot) for c in mat_poev_slide__hist if c > 0)
        return {
            "entity": "SlideDeck",
            "bins": mat_poev_slide__hist,
            "entropy": round(mat_poev_slide__ent, 4),
        }

    def filter_slide_deck_above_poev(self, min_version_num: float = 29.5) -> List[MaterialsPolicyEvaluatorSlideDeckRecord]:
        """Return SlideDeck records in policy_evaluator where version_num_poev >= threshold."""
        return [r for r in self._mat_poev_slide__registry.values() if r.version_num_poev >= min_version_num]

    def export_slide_deck_snapshot_poev(self) -> str:
        """Serialize SlideDeck policy_evaluator registry state as JSON snapshot."""
        mat_poev_slide__rows = [
            {
                "id": r.slide_deck_id,
                "stage": r.materials_poev_stage,
                "version_num": r.version_num_poev,
                "score": r.compute_slide_deck_score_poev(),
            }
            for r in self._mat_poev_slide__registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "policy_evaluator", "entity": "SlideDeck", "rows": mat_poev_slide__rows}, indent=2)

@dataclass
class MaterialsPolicyEvaluatorDownloadQuotaRecord:
    """Institutional Policy Evaluator record for DownloadQuota in Materials (MAT)."""
    download_quota_id: str
    materials_poev_stage: str = "UPLOADED"
    byte_size_poev: float = 5.8
    mat_poev_downlo_tags: List[str] = field(default_factory=lambda: ["MAT", "poev", "download_quota"])
    mat_poev_downlo_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_download_quota_score_poev(self, weight: float = 1.38) -> float:
        """Evaluate poev weighted byte_size score for DownloadQuota."""
        mat_poev_downlo_raw = (self.byte_size_poev * weight) + 0.8
        mat_poev_downlo_clamped = max(5.0, min(176.0, mat_poev_downlo_raw))
        return round(mat_poev_downlo_clamped, 4)

    def validate_download_quota_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify DownloadQuota policy_evaluator invariants and byte_size bounds [5.0, 176.0]."""
        mat_poev_downlo_issues: List[str] = []
        if not self.download_quota_id:
            mat_poev_downlo_issues.append("MAT-poev-05: missing download_quota_id")
        if self.byte_size_poev < 5.0 or self.byte_size_poev > 176.0:
            mat_poev_downlo_issues.append(f"MAT-poev-05: byte_size={self.byte_size_poev} outside [5.0, 176.0]")
        if self.materials_poev_stage not in MAT_POLICY_EVALUATOR_STATES:
            mat_poev_downlo_issues.append(f"MAT-poev-05: invalid stage {self.materials_poev_stage}")
        return len(mat_poev_downlo_issues) == 0, mat_poev_downlo_issues


class MaterialsPolicyEvaluatorDownloadQuotaProcessor:
    """Institutional Policy Evaluator processor for DownloadQuota within Materials (MAT)."""

    MAT_DOWNLOAD_QUOTA_LIMIT = 176
    MAT_DOWNLOAD_QUOTA_FACTOR = 1.38

    def __init__(self):
        self._mat_poev_downlo_registry: Dict[str, MaterialsPolicyEvaluatorDownloadQuotaRecord] = {}
        self._mat_poev_downlo_audit: List[str] = []

    def upsert_download_quota_poev(self, rec_id: str, value: float, stage: str = "UPLOADED") -> MaterialsPolicyEvaluatorDownloadQuotaRecord:
        """Create or update DownloadQuota record with byte_size in policy_evaluator."""
        mat_poev_downlo_rec = MaterialsPolicyEvaluatorDownloadQuotaRecord(
            download_quota_id=rec_id,
            materials_poev_stage=stage,
            byte_size_poev=float(value),
        )
        self._mat_poev_downlo_registry[rec_id] = mat_poev_downlo_rec
        self._mat_poev_downlo_audit.append(f"MAT:poev:DownloadQuota:{rec_id}={value:.2f}")
        return mat_poev_downlo_rec

    def evaluate_download_quota_cohort(self, mat_poev_downlo_samples: List[float]) -> Dict[str, Any]:
        """Compute DownloadQuota cohort dispersion and z-score outlier count."""
        if not mat_poev_downlo_samples:
            return {"entity": "DownloadQuota", "mode": "zscore_poev", "count": 0, "mean": 0.0, "outliers": 0}
        mat_poev_downlo_scaled = [round((v * self.MAT_DOWNLOAD_QUOTA_FACTOR) + 0.8, 4) for v in mat_poev_downlo_samples]
        mat_poev_downlo_n = len(mat_poev_downlo_scaled)
        mat_poev_downlo_mean = sum(mat_poev_downlo_scaled) / float(mat_poev_downlo_n)
        mat_poev_downlo_var = sum((x - mat_poev_downlo_mean) ** 2 for x in mat_poev_downlo_scaled) / float(mat_poev_downlo_n)
        mat_poev_downlo_std = math.sqrt(mat_poev_downlo_var) or 1e-6
        mat_poev_downlo_outliers = sum(1 for x in mat_poev_downlo_scaled if abs(x - mat_poev_downlo_mean) > 2.0 * mat_poev_downlo_std)
        return {
            "entity": "DownloadQuota",
            "metric": "byte_size",
            "count": mat_poev_downlo_n,
            "mean": round(mat_poev_downlo_mean, 4),
            "std_dev": round(mat_poev_downlo_std, 4),
            "outliers": mat_poev_downlo_outliers,
        }

    def filter_download_quota_above_poev(self, min_byte_size: float = 19.0) -> List[MaterialsPolicyEvaluatorDownloadQuotaRecord]:
        """Return DownloadQuota records in policy_evaluator where byte_size_poev >= threshold."""
        return [r for r in self._mat_poev_downlo_registry.values() if r.byte_size_poev >= min_byte_size]

    def export_download_quota_snapshot_poev(self) -> str:
        """Serialize DownloadQuota policy_evaluator registry state as JSON snapshot."""
        mat_poev_downlo_rows = [
            {
                "id": r.download_quota_id,
                "stage": r.materials_poev_stage,
                "byte_size": r.byte_size_poev,
                "score": r.compute_download_quota_score_poev(),
            }
            for r in self._mat_poev_downlo_registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "policy_evaluator", "entity": "DownloadQuota", "rows": mat_poev_downlo_rows}, indent=2)

@dataclass
class MaterialsPolicyEvaluatorVersionTagRecord:
    """Institutional Policy Evaluator record for VersionTag in Materials (MAT)."""
    version_tag_id: str
    materials_poev_stage: str = "INDEXED"
    checksum_ops_poev: float = 19.6
    mat_poev_versio_tags: List[str] = field(default_factory=lambda: ["MAT", "poev", "version_tag"])
    mat_poev_versio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_version_tag_score_poev(self, weight: float = 1.55) -> float:
        """Evaluate poev weighted checksum_ops score for VersionTag."""
        mat_poev_versio_raw = (self.checksum_ops_poev * weight) + 3.6
        mat_poev_versio_clamped = max(16.0, min(55.0, mat_poev_versio_raw))
        return round(mat_poev_versio_clamped, 4)

    def validate_version_tag_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify VersionTag policy_evaluator invariants and checksum_ops bounds [16.0, 55.0]."""
        mat_poev_versio_issues: List[str] = []
        if not self.version_tag_id:
            mat_poev_versio_issues.append("MAT-poev-06: missing version_tag_id")
        if self.checksum_ops_poev < 16.0 or self.checksum_ops_poev > 55.0:
            mat_poev_versio_issues.append(f"MAT-poev-06: checksum_ops={self.checksum_ops_poev} outside [16.0, 55.0]")
        if self.materials_poev_stage not in MAT_POLICY_EVALUATOR_STATES:
            mat_poev_versio_issues.append(f"MAT-poev-06: invalid stage {self.materials_poev_stage}")
        return len(mat_poev_versio_issues) == 0, mat_poev_versio_issues


class MaterialsPolicyEvaluatorVersionTagProcessor:
    """Institutional Policy Evaluator processor for VersionTag within Materials (MAT)."""

    MAT_VERSION_TAG_LIMIT = 55
    MAT_VERSION_TAG_FACTOR = 1.55

    def __init__(self):
        self._mat_poev_versio_registry: Dict[str, MaterialsPolicyEvaluatorVersionTagRecord] = {}
        self._mat_poev_versio_audit: List[str] = []

    def upsert_version_tag_poev(self, rec_id: str, value: float, stage: str = "INDEXED") -> MaterialsPolicyEvaluatorVersionTagRecord:
        """Create or update VersionTag record with checksum_ops in policy_evaluator."""
        mat_poev_versio_rec = MaterialsPolicyEvaluatorVersionTagRecord(
            version_tag_id=rec_id,
            materials_poev_stage=stage,
            checksum_ops_poev=float(value),
        )
        self._mat_poev_versio_registry[rec_id] = mat_poev_versio_rec
        self._mat_poev_versio_audit.append(f"MAT:poev:VersionTag:{rec_id}={value:.2f}")
        return mat_poev_versio_rec

    def smooth_version_tag_series(self, mat_poev_versio_series: List[float], alpha: float = 0.3) -> Dict[str, Any]:
        """Apply exponential smoothing over VersionTag checksum_ops time series."""
        if not mat_poev_versio_series:
            return {"entity": "VersionTag", "mode": "ema_poev", "ema": 0.0, "slope": 0.0}
        mat_poev_versio_ema = mat_poev_versio_series[0] * self.MAT_VERSION_TAG_FACTOR
        mat_poev_versio_prev = mat_poev_versio_ema
        for mat_poev_versio_pt in mat_poev_versio_series[1:]:
            mat_poev_versio_prev = mat_poev_versio_ema
            mat_poev_versio_adj = (mat_poev_versio_pt * self.MAT_VERSION_TAG_FACTOR) + 3.6
            mat_poev_versio_ema = (alpha * mat_poev_versio_adj) + ((1.0 - alpha) * mat_poev_versio_ema)
        return {
            "entity": "VersionTag",
            "metric": "checksum_ops",
            "ema": round(mat_poev_versio_ema, 4),
            "slope": round(mat_poev_versio_ema - mat_poev_versio_prev, 4),
        }

    def filter_version_tag_above_poev(self, min_checksum_ops: float = 33.5) -> List[MaterialsPolicyEvaluatorVersionTagRecord]:
        """Return VersionTag records in policy_evaluator where checksum_ops_poev >= threshold."""
        return [r for r in self._mat_poev_versio_registry.values() if r.checksum_ops_poev >= min_checksum_ops]

    def export_version_tag_snapshot_poev(self) -> str:
        """Serialize VersionTag policy_evaluator registry state as JSON snapshot."""
        mat_poev_versio_rows = [
            {
                "id": r.version_tag_id,
                "stage": r.materials_poev_stage,
                "checksum_ops": r.checksum_ops_poev,
                "score": r.compute_version_tag_score_poev(),
            }
            for r in self._mat_poev_versio_registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "policy_evaluator", "entity": "VersionTag", "rows": mat_poev_versio_rows}, indent=2)
