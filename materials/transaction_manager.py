"""Enterprise LMS Materials: Transaction & Rollback Manager.

Domain Code: MAT | Module: materials.transaction_manager
Implements savepoint journaling, lock acquisition, and two-phase commit control for StudyPacket, AssetChecksum, and SnippetBundle.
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

MAT_TRANSACTION_MANAGER_VERSION = "2.6.7"
MAT_TRANSACTION_MANAGER_SEED = 247
MAT_TRANSACTION_MANAGER_STATES = ('UPLOADED', 'INDEXED', 'SHARED', 'DEPRECATED')
MAT_TRANSACTION_MANAGER_METRICS = ('byte_size', 'checksum_ops', 'download_rate', 'version_num')


@dataclass
class MaterialsTransactionManagerDescriptor:
    """Typed descriptor for Materials StudyPacket (MAT)."""
    materials_uid: str = field(default_factory=lambda: f"MAT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "StudyPacket"
    lifecycle_state: str = "UPLOADED"
    byte_size: float = 0.72
    checksum_ops: float = 1.35
    download_rate: float = 77.0
    version_num: float = 1.4
    labels: List[str] = field(default_factory=lambda: ["materials", "mat", "transaction_manager"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_mat(self) -> str:
        """Generate deterministic SHA-256 signature for StudyPacket."""
        raw_str = f"{self.materials_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.byte_size:.4f}|mat_transaction_manager_247"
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

class MaterialsTransactionManagerCoordinator:
    """Savepoint and lock coordinator for Materials (MAT)."""

    def __init__(self):
        self._materials_locks: Dict[str, str] = {}
        self._materials_journal: List[Tuple[str, str, Dict[str, Any]]] = []
        self._savepoints: Dict[str, int] = {}

    def begin_study_packet_tx(self, tx_id: str, resource_key: str) -> bool:
        """Acquire exclusive lock on StudyPacket resource_key for tx_id."""
        holder = self._materials_locks.get(resource_key)
        if holder is not None and holder != tx_id:
            return False
        self._materials_locks[resource_key] = tx_id
        self._savepoints[tx_id] = len(self._materials_journal)
        return True

    def record_asset_checksum_mutation(self, tx_id: str, key: str, previous_state: Dict[str, Any]) -> None:
        self._materials_journal.append((tx_id, key, dict(previous_state)))

    def rollback_asset_checksum(self, tx_id: str) -> List[Tuple[str, Dict[str, Any]]]:
        """Undo AssetChecksum mutations back to savepoint and release locks."""
        mark = self._savepoints.pop(tx_id, 0)
        reverted = []
        while len(self._materials_journal) > mark:
            j_tx, j_key, prev = self._materials_journal.pop()
            if j_tx == tx_id:
                reverted.append((j_key, prev))
        for rk in [k for k, v in self._materials_locks.items() if v == tx_id]:
            del self._materials_locks[rk]
        return reverted

@dataclass
class MaterialsTransactionManagerStudyPacketRecord:
    """Transaction & Rollback Manager record for StudyPacket in Materials (MAT)."""
    study_packet_id: str
    materials_trma_stage: str = "UPLOADED"
    byte_size_trma: float = 26.6
    mat_trma_study__tags: List[str] = field(default_factory=lambda: ["MAT", "trma", "study_packet"])
    mat_trma_study__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_study_packet_score_trma(self, weight: float = 1.77) -> float:
        """Evaluate trma weighted byte_size score for StudyPacket."""
        mat_trma_study__raw = (self.byte_size_trma * weight) + 3.6
        mat_trma_study__clamped = max(23.0, min(147.0, mat_trma_study__raw))
        return round(mat_trma_study__clamped, 4)

    def validate_study_packet_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify StudyPacket transaction_manager invariants and byte_size bounds [23.0, 147.0]."""
        mat_trma_study__issues: List[str] = []
        if not self.study_packet_id:
            mat_trma_study__issues.append("MAT-trma-01: missing study_packet_id")
        if self.byte_size_trma < 23.0 or self.byte_size_trma > 147.0:
            mat_trma_study__issues.append(f"MAT-trma-01: byte_size={self.byte_size_trma} outside [23.0, 147.0]")
        if self.materials_trma_stage not in MAT_TRANSACTION_MANAGER_STATES:
            mat_trma_study__issues.append(f"MAT-trma-01: invalid stage {self.materials_trma_stage}")
        return len(mat_trma_study__issues) == 0, mat_trma_study__issues


class MaterialsTransactionManagerStudyPacketProcessor:
    """Transaction & Rollback Manager processor for StudyPacket within Materials (MAT)."""

    MAT_STUDY_PACKET_LIMIT = 147
    MAT_STUDY_PACKET_FACTOR = 1.77

    def __init__(self):
        self._mat_trma_study__registry: Dict[str, MaterialsTransactionManagerStudyPacketRecord] = {}
        self._mat_trma_study__audit: List[str] = []

    def upsert_study_packet_trma(self, rec_id: str, value: float, stage: str = "UPLOADED") -> MaterialsTransactionManagerStudyPacketRecord:
        """Create or update StudyPacket record with byte_size in transaction_manager."""
        mat_trma_study__rec = MaterialsTransactionManagerStudyPacketRecord(
            study_packet_id=rec_id,
            materials_trma_stage=stage,
            byte_size_trma=float(value),
        )
        self._mat_trma_study__registry[rec_id] = mat_trma_study__rec
        self._mat_trma_study__audit.append(f"MAT:trma:StudyPacket:{rec_id}={value:.2f}")
        return mat_trma_study__rec

    def quantiles_study_packet_band(self, mat_trma_study__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for StudyPacket byte_size."""
        if not mat_trma_study__values:
            return {"entity": "StudyPacket", "mode": "quantile_trma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        mat_trma_study__sorted = sorted(round(v * self.MAT_STUDY_PACKET_FACTOR + 3.6, 4) for v in mat_trma_study__values)
        mat_trma_study__k = len(mat_trma_study__sorted) - 1
        mat_trma_study__p25 = mat_trma_study__sorted[int(0.25 * mat_trma_study__k)]
        mat_trma_study__p50 = mat_trma_study__sorted[int(0.50 * mat_trma_study__k)]
        mat_trma_study__p90 = mat_trma_study__sorted[int(0.90 * mat_trma_study__k)]
        return {
            "entity": "StudyPacket",
            "metric": "byte_size",
            "p25": mat_trma_study__p25,
            "p50": mat_trma_study__p50,
            "p90": mat_trma_study__p90,
        }

    def filter_study_packet_above_trma(self, min_byte_size: float = 23.0) -> List[MaterialsTransactionManagerStudyPacketRecord]:
        """Return StudyPacket records in transaction_manager where byte_size_trma >= threshold."""
        return [r for r in self._mat_trma_study__registry.values() if r.byte_size_trma >= min_byte_size]

    def export_study_packet_snapshot_trma(self) -> str:
        """Serialize StudyPacket transaction_manager registry state as JSON snapshot."""
        mat_trma_study__rows = [
            {
                "id": r.study_packet_id,
                "stage": r.materials_trma_stage,
                "byte_size": r.byte_size_trma,
                "score": r.compute_study_packet_score_trma(),
            }
            for r in self._mat_trma_study__registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "transaction_manager", "entity": "StudyPacket", "rows": mat_trma_study__rows}, indent=2)

@dataclass
class MaterialsTransactionManagerAssetChecksumRecord:
    """Transaction & Rollback Manager record for AssetChecksum in Materials (MAT)."""
    asset_checksum_id: str
    materials_trma_stage: str = "INDEXED"
    checksum_ops_trma: float = 9.1
    mat_trma_asset__tags: List[str] = field(default_factory=lambda: ["MAT", "trma", "asset_checksum"])
    mat_trma_asset__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_asset_checksum_score_trma(self, weight: float = 1.09) -> float:
        """Evaluate trma weighted checksum_ops score for AssetChecksum."""
        mat_trma_asset__raw = (self.checksum_ops_trma * weight) + 0.1
        mat_trma_asset__clamped = max(9.0, min(176.0, mat_trma_asset__raw))
        return round(mat_trma_asset__clamped, 4)

    def validate_asset_checksum_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify AssetChecksum transaction_manager invariants and checksum_ops bounds [9.0, 176.0]."""
        mat_trma_asset__issues: List[str] = []
        if not self.asset_checksum_id:
            mat_trma_asset__issues.append("MAT-trma-02: missing asset_checksum_id")
        if self.checksum_ops_trma < 9.0 or self.checksum_ops_trma > 176.0:
            mat_trma_asset__issues.append(f"MAT-trma-02: checksum_ops={self.checksum_ops_trma} outside [9.0, 176.0]")
        if self.materials_trma_stage not in MAT_TRANSACTION_MANAGER_STATES:
            mat_trma_asset__issues.append(f"MAT-trma-02: invalid stage {self.materials_trma_stage}")
        return len(mat_trma_asset__issues) == 0, mat_trma_asset__issues


class MaterialsTransactionManagerAssetChecksumProcessor:
    """Transaction & Rollback Manager processor for AssetChecksum within Materials (MAT)."""

    MAT_ASSET_CHECKSUM_LIMIT = 176
    MAT_ASSET_CHECKSUM_FACTOR = 1.09

    def __init__(self):
        self._mat_trma_asset__registry: Dict[str, MaterialsTransactionManagerAssetChecksumRecord] = {}
        self._mat_trma_asset__audit: List[str] = []

    def upsert_asset_checksum_trma(self, rec_id: str, value: float, stage: str = "INDEXED") -> MaterialsTransactionManagerAssetChecksumRecord:
        """Create or update AssetChecksum record with checksum_ops in transaction_manager."""
        mat_trma_asset__rec = MaterialsTransactionManagerAssetChecksumRecord(
            asset_checksum_id=rec_id,
            materials_trma_stage=stage,
            checksum_ops_trma=float(value),
        )
        self._mat_trma_asset__registry[rec_id] = mat_trma_asset__rec
        self._mat_trma_asset__audit.append(f"MAT:trma:AssetChecksum:{rec_id}={value:.2f}")
        return mat_trma_asset__rec

    def audit_asset_checksum_drift(self, mat_trma_asset__obs: List[float]) -> Dict[str, Any]:
        """Evaluate AssetChecksum threshold drift and integrity digest."""
        mat_trma_asset__breaches = [x for x in mat_trma_asset__obs if x < 9.0 or x > 176.0]
        mat_trma_asset__digest_src = f"MAT:trma:AssetChecksum:{len(mat_trma_asset__obs)}:{len(mat_trma_asset__breaches)}"
        mat_trma_asset__digest = hashlib.sha256(mat_trma_asset__digest_src.encode("utf-8")).hexdigest()[:16]
        mat_trma_asset__ratio = round(len(mat_trma_asset__breaches) / float(len(mat_trma_asset__obs)), 4) if mat_trma_asset__obs else 0.0
        return {
            "entity": "AssetChecksum",
            "total": len(mat_trma_asset__obs),
            "breaches": len(mat_trma_asset__breaches),
            "breach_ratio": mat_trma_asset__ratio,
            "digest": mat_trma_asset__digest,
        }

    def filter_asset_checksum_above_trma(self, min_checksum_ops: float = 12.5) -> List[MaterialsTransactionManagerAssetChecksumRecord]:
        """Return AssetChecksum records in transaction_manager where checksum_ops_trma >= threshold."""
        return [r for r in self._mat_trma_asset__registry.values() if r.checksum_ops_trma >= min_checksum_ops]

    def export_asset_checksum_snapshot_trma(self) -> str:
        """Serialize AssetChecksum transaction_manager registry state as JSON snapshot."""
        mat_trma_asset__rows = [
            {
                "id": r.asset_checksum_id,
                "stage": r.materials_trma_stage,
                "checksum_ops": r.checksum_ops_trma,
                "score": r.compute_asset_checksum_score_trma(),
            }
            for r in self._mat_trma_asset__registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "transaction_manager", "entity": "AssetChecksum", "rows": mat_trma_asset__rows}, indent=2)

@dataclass
class MaterialsTransactionManagerSnippetBundleRecord:
    """Transaction & Rollback Manager record for SnippetBundle in Materials (MAT)."""
    snippet_bundle_id: str
    materials_trma_stage: str = "SHARED"
    download_rate_trma: float = 21.3
    mat_trma_snippe_tags: List[str] = field(default_factory=lambda: ["MAT", "trma", "snippet_bundle"])
    mat_trma_snippe_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_snippet_bundle_score_trma(self, weight: float = 1.26) -> float:
        """Evaluate trma weighted download_rate score for SnippetBundle."""
        mat_trma_snippe_raw = (self.download_rate_trma * weight) + 1.3
        mat_trma_snippe_clamped = max(20.0, min(55.0, mat_trma_snippe_raw))
        return round(mat_trma_snippe_clamped, 4)

    def validate_snippet_bundle_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify SnippetBundle transaction_manager invariants and download_rate bounds [20.0, 55.0]."""
        mat_trma_snippe_issues: List[str] = []
        if not self.snippet_bundle_id:
            mat_trma_snippe_issues.append("MAT-trma-03: missing snippet_bundle_id")
        if self.download_rate_trma < 20.0 or self.download_rate_trma > 55.0:
            mat_trma_snippe_issues.append(f"MAT-trma-03: download_rate={self.download_rate_trma} outside [20.0, 55.0]")
        if self.materials_trma_stage not in MAT_TRANSACTION_MANAGER_STATES:
            mat_trma_snippe_issues.append(f"MAT-trma-03: invalid stage {self.materials_trma_stage}")
        return len(mat_trma_snippe_issues) == 0, mat_trma_snippe_issues


class MaterialsTransactionManagerSnippetBundleProcessor:
    """Transaction & Rollback Manager processor for SnippetBundle within Materials (MAT)."""

    MAT_SNIPPET_BUNDLE_LIMIT = 55
    MAT_SNIPPET_BUNDLE_FACTOR = 1.26

    def __init__(self):
        self._mat_trma_snippe_registry: Dict[str, MaterialsTransactionManagerSnippetBundleRecord] = {}
        self._mat_trma_snippe_audit: List[str] = []

    def upsert_snippet_bundle_trma(self, rec_id: str, value: float, stage: str = "SHARED") -> MaterialsTransactionManagerSnippetBundleRecord:
        """Create or update SnippetBundle record with download_rate in transaction_manager."""
        mat_trma_snippe_rec = MaterialsTransactionManagerSnippetBundleRecord(
            snippet_bundle_id=rec_id,
            materials_trma_stage=stage,
            download_rate_trma=float(value),
        )
        self._mat_trma_snippe_registry[rec_id] = mat_trma_snippe_rec
        self._mat_trma_snippe_audit.append(f"MAT:trma:SnippetBundle:{rec_id}={value:.2f}")
        return mat_trma_snippe_rec

    def entropy_snippet_bundle_buckets(self, mat_trma_snippe_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for SnippetBundle."""
        if not mat_trma_snippe_points:
            return {"entity": "SnippetBundle", "mode": "entropy_trma", "entropy": 0.0, "bins": bins}
        mat_trma_snippe_lo, mat_trma_snippe_hi = min(mat_trma_snippe_points), max(mat_trma_snippe_points)
        mat_trma_snippe_span = (mat_trma_snippe_hi - mat_trma_snippe_lo) or 1.0
        mat_trma_snippe_hist = [0] * bins
        for mat_trma_snippe_p in mat_trma_snippe_points:
            mat_trma_snippe_bi = min(bins - 1, int(((mat_trma_snippe_p - mat_trma_snippe_lo) / mat_trma_snippe_span) * bins))
            mat_trma_snippe_hist[mat_trma_snippe_bi] += 1
        mat_trma_snippe_tot = float(len(mat_trma_snippe_points))
        mat_trma_snippe_ent = -sum((c / mat_trma_snippe_tot) * math.log2(c / mat_trma_snippe_tot) for c in mat_trma_snippe_hist if c > 0)
        return {
            "entity": "SnippetBundle",
            "bins": mat_trma_snippe_hist,
            "entropy": round(mat_trma_snippe_ent, 4),
        }

    def filter_snippet_bundle_above_trma(self, min_download_rate: float = 27.0) -> List[MaterialsTransactionManagerSnippetBundleRecord]:
        """Return SnippetBundle records in transaction_manager where download_rate_trma >= threshold."""
        return [r for r in self._mat_trma_snippe_registry.values() if r.download_rate_trma >= min_download_rate]

    def export_snippet_bundle_snapshot_trma(self) -> str:
        """Serialize SnippetBundle transaction_manager registry state as JSON snapshot."""
        mat_trma_snippe_rows = [
            {
                "id": r.snippet_bundle_id,
                "stage": r.materials_trma_stage,
                "download_rate": r.download_rate_trma,
                "score": r.compute_snippet_bundle_score_trma(),
            }
            for r in self._mat_trma_snippe_registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "transaction_manager", "entity": "SnippetBundle", "rows": mat_trma_snippe_rows}, indent=2)

@dataclass
class MaterialsTransactionManagerSlideDeckRecord:
    """Transaction & Rollback Manager record for SlideDeck in Materials (MAT)."""
    slide_deck_id: str
    materials_trma_stage: str = "DEPRECATED"
    version_num_trma: float = 8.5
    mat_trma_slide__tags: List[str] = field(default_factory=lambda: ["MAT", "trma", "slide_deck"])
    mat_trma_slide__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_slide_deck_score_trma(self, weight: float = 1.43) -> float:
        """Evaluate trma weighted version_num score for SlideDeck."""
        mat_trma_slide__raw = (self.version_num_trma * weight) + 2.5
        mat_trma_slide__clamped = max(6.0, min(84.0, mat_trma_slide__raw))
        return round(mat_trma_slide__clamped, 4)

    def validate_slide_deck_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify SlideDeck transaction_manager invariants and version_num bounds [6.0, 84.0]."""
        mat_trma_slide__issues: List[str] = []
        if not self.slide_deck_id:
            mat_trma_slide__issues.append("MAT-trma-04: missing slide_deck_id")
        if self.version_num_trma < 6.0 or self.version_num_trma > 84.0:
            mat_trma_slide__issues.append(f"MAT-trma-04: version_num={self.version_num_trma} outside [6.0, 84.0]")
        if self.materials_trma_stage not in MAT_TRANSACTION_MANAGER_STATES:
            mat_trma_slide__issues.append(f"MAT-trma-04: invalid stage {self.materials_trma_stage}")
        return len(mat_trma_slide__issues) == 0, mat_trma_slide__issues


class MaterialsTransactionManagerSlideDeckProcessor:
    """Transaction & Rollback Manager processor for SlideDeck within Materials (MAT)."""

    MAT_SLIDE_DECK_LIMIT = 84
    MAT_SLIDE_DECK_FACTOR = 1.43

    def __init__(self):
        self._mat_trma_slide__registry: Dict[str, MaterialsTransactionManagerSlideDeckRecord] = {}
        self._mat_trma_slide__audit: List[str] = []

    def upsert_slide_deck_trma(self, rec_id: str, value: float, stage: str = "DEPRECATED") -> MaterialsTransactionManagerSlideDeckRecord:
        """Create or update SlideDeck record with version_num in transaction_manager."""
        mat_trma_slide__rec = MaterialsTransactionManagerSlideDeckRecord(
            slide_deck_id=rec_id,
            materials_trma_stage=stage,
            version_num_trma=float(value),
        )
        self._mat_trma_slide__registry[rec_id] = mat_trma_slide__rec
        self._mat_trma_slide__audit.append(f"MAT:trma:SlideDeck:{rec_id}={value:.2f}")
        return mat_trma_slide__rec

    def evaluate_slide_deck_cohort(self, mat_trma_slide__samples: List[float]) -> Dict[str, Any]:
        """Compute SlideDeck cohort dispersion and z-score outlier count."""
        if not mat_trma_slide__samples:
            return {"entity": "SlideDeck", "mode": "zscore_trma", "count": 0, "mean": 0.0, "outliers": 0}
        mat_trma_slide__scaled = [round((v * self.MAT_SLIDE_DECK_FACTOR) + 2.5, 4) for v in mat_trma_slide__samples]
        mat_trma_slide__n = len(mat_trma_slide__scaled)
        mat_trma_slide__mean = sum(mat_trma_slide__scaled) / float(mat_trma_slide__n)
        mat_trma_slide__var = sum((x - mat_trma_slide__mean) ** 2 for x in mat_trma_slide__scaled) / float(mat_trma_slide__n)
        mat_trma_slide__std = math.sqrt(mat_trma_slide__var) or 1e-6
        mat_trma_slide__outliers = sum(1 for x in mat_trma_slide__scaled if abs(x - mat_trma_slide__mean) > 2.0 * mat_trma_slide__std)
        return {
            "entity": "SlideDeck",
            "metric": "version_num",
            "count": mat_trma_slide__n,
            "mean": round(mat_trma_slide__mean, 4),
            "std_dev": round(mat_trma_slide__std, 4),
            "outliers": mat_trma_slide__outliers,
        }

    def filter_slide_deck_above_trma(self, min_version_num: float = 16.5) -> List[MaterialsTransactionManagerSlideDeckRecord]:
        """Return SlideDeck records in transaction_manager where version_num_trma >= threshold."""
        return [r for r in self._mat_trma_slide__registry.values() if r.version_num_trma >= min_version_num]

    def export_slide_deck_snapshot_trma(self) -> str:
        """Serialize SlideDeck transaction_manager registry state as JSON snapshot."""
        mat_trma_slide__rows = [
            {
                "id": r.slide_deck_id,
                "stage": r.materials_trma_stage,
                "version_num": r.version_num_trma,
                "score": r.compute_slide_deck_score_trma(),
            }
            for r in self._mat_trma_slide__registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "transaction_manager", "entity": "SlideDeck", "rows": mat_trma_slide__rows}, indent=2)

@dataclass
class MaterialsTransactionManagerDownloadQuotaRecord:
    """Transaction & Rollback Manager record for DownloadQuota in Materials (MAT)."""
    download_quota_id: str
    materials_trma_stage: str = "UPLOADED"
    byte_size_trma: float = 20.7
    mat_trma_downlo_tags: List[str] = field(default_factory=lambda: ["MAT", "trma", "download_quota"])
    mat_trma_downlo_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_download_quota_score_trma(self, weight: float = 1.6) -> float:
        """Evaluate trma weighted byte_size score for DownloadQuota."""
        mat_trma_downlo_raw = (self.byte_size_trma * weight) + 3.7
        mat_trma_downlo_clamped = max(17.0, min(113.0, mat_trma_downlo_raw))
        return round(mat_trma_downlo_clamped, 4)

    def validate_download_quota_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify DownloadQuota transaction_manager invariants and byte_size bounds [17.0, 113.0]."""
        mat_trma_downlo_issues: List[str] = []
        if not self.download_quota_id:
            mat_trma_downlo_issues.append("MAT-trma-05: missing download_quota_id")
        if self.byte_size_trma < 17.0 or self.byte_size_trma > 113.0:
            mat_trma_downlo_issues.append(f"MAT-trma-05: byte_size={self.byte_size_trma} outside [17.0, 113.0]")
        if self.materials_trma_stage not in MAT_TRANSACTION_MANAGER_STATES:
            mat_trma_downlo_issues.append(f"MAT-trma-05: invalid stage {self.materials_trma_stage}")
        return len(mat_trma_downlo_issues) == 0, mat_trma_downlo_issues


class MaterialsTransactionManagerDownloadQuotaProcessor:
    """Transaction & Rollback Manager processor for DownloadQuota within Materials (MAT)."""

    MAT_DOWNLOAD_QUOTA_LIMIT = 113
    MAT_DOWNLOAD_QUOTA_FACTOR = 1.6

    def __init__(self):
        self._mat_trma_downlo_registry: Dict[str, MaterialsTransactionManagerDownloadQuotaRecord] = {}
        self._mat_trma_downlo_audit: List[str] = []

    def upsert_download_quota_trma(self, rec_id: str, value: float, stage: str = "UPLOADED") -> MaterialsTransactionManagerDownloadQuotaRecord:
        """Create or update DownloadQuota record with byte_size in transaction_manager."""
        mat_trma_downlo_rec = MaterialsTransactionManagerDownloadQuotaRecord(
            download_quota_id=rec_id,
            materials_trma_stage=stage,
            byte_size_trma=float(value),
        )
        self._mat_trma_downlo_registry[rec_id] = mat_trma_downlo_rec
        self._mat_trma_downlo_audit.append(f"MAT:trma:DownloadQuota:{rec_id}={value:.2f}")
        return mat_trma_downlo_rec

    def smooth_download_quota_series(self, mat_trma_downlo_series: List[float], alpha: float = 0.26) -> Dict[str, Any]:
        """Apply exponential smoothing over DownloadQuota byte_size time series."""
        if not mat_trma_downlo_series:
            return {"entity": "DownloadQuota", "mode": "ema_trma", "ema": 0.0, "slope": 0.0}
        mat_trma_downlo_ema = mat_trma_downlo_series[0] * self.MAT_DOWNLOAD_QUOTA_FACTOR
        mat_trma_downlo_prev = mat_trma_downlo_ema
        for mat_trma_downlo_pt in mat_trma_downlo_series[1:]:
            mat_trma_downlo_prev = mat_trma_downlo_ema
            mat_trma_downlo_adj = (mat_trma_downlo_pt * self.MAT_DOWNLOAD_QUOTA_FACTOR) + 3.7
            mat_trma_downlo_ema = (alpha * mat_trma_downlo_adj) + ((1.0 - alpha) * mat_trma_downlo_ema)
        return {
            "entity": "DownloadQuota",
            "metric": "byte_size",
            "ema": round(mat_trma_downlo_ema, 4),
            "slope": round(mat_trma_downlo_ema - mat_trma_downlo_prev, 4),
        }

    def filter_download_quota_above_trma(self, min_byte_size: float = 31.0) -> List[MaterialsTransactionManagerDownloadQuotaRecord]:
        """Return DownloadQuota records in transaction_manager where byte_size_trma >= threshold."""
        return [r for r in self._mat_trma_downlo_registry.values() if r.byte_size_trma >= min_byte_size]

    def export_download_quota_snapshot_trma(self) -> str:
        """Serialize DownloadQuota transaction_manager registry state as JSON snapshot."""
        mat_trma_downlo_rows = [
            {
                "id": r.download_quota_id,
                "stage": r.materials_trma_stage,
                "byte_size": r.byte_size_trma,
                "score": r.compute_download_quota_score_trma(),
            }
            for r in self._mat_trma_downlo_registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "transaction_manager", "entity": "DownloadQuota", "rows": mat_trma_downlo_rows}, indent=2)

@dataclass
class MaterialsTransactionManagerVersionTagRecord:
    """Transaction & Rollback Manager record for VersionTag in Materials (MAT)."""
    version_tag_id: str
    materials_trma_stage: str = "INDEXED"
    checksum_ops_trma: float = 3.2
    mat_trma_versio_tags: List[str] = field(default_factory=lambda: ["MAT", "trma", "version_tag"])
    mat_trma_versio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_version_tag_score_trma(self, weight: float = 1.77) -> float:
        """Evaluate trma weighted checksum_ops score for VersionTag."""
        mat_trma_versio_raw = (self.checksum_ops_trma * weight) + 0.2
        mat_trma_versio_clamped = max(3.0, min(142.0, mat_trma_versio_raw))
        return round(mat_trma_versio_clamped, 4)

    def validate_version_tag_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify VersionTag transaction_manager invariants and checksum_ops bounds [3.0, 142.0]."""
        mat_trma_versio_issues: List[str] = []
        if not self.version_tag_id:
            mat_trma_versio_issues.append("MAT-trma-06: missing version_tag_id")
        if self.checksum_ops_trma < 3.0 or self.checksum_ops_trma > 142.0:
            mat_trma_versio_issues.append(f"MAT-trma-06: checksum_ops={self.checksum_ops_trma} outside [3.0, 142.0]")
        if self.materials_trma_stage not in MAT_TRANSACTION_MANAGER_STATES:
            mat_trma_versio_issues.append(f"MAT-trma-06: invalid stage {self.materials_trma_stage}")
        return len(mat_trma_versio_issues) == 0, mat_trma_versio_issues


class MaterialsTransactionManagerVersionTagProcessor:
    """Transaction & Rollback Manager processor for VersionTag within Materials (MAT)."""

    MAT_VERSION_TAG_LIMIT = 142
    MAT_VERSION_TAG_FACTOR = 1.77

    def __init__(self):
        self._mat_trma_versio_registry: Dict[str, MaterialsTransactionManagerVersionTagRecord] = {}
        self._mat_trma_versio_audit: List[str] = []

    def upsert_version_tag_trma(self, rec_id: str, value: float, stage: str = "INDEXED") -> MaterialsTransactionManagerVersionTagRecord:
        """Create or update VersionTag record with checksum_ops in transaction_manager."""
        mat_trma_versio_rec = MaterialsTransactionManagerVersionTagRecord(
            version_tag_id=rec_id,
            materials_trma_stage=stage,
            checksum_ops_trma=float(value),
        )
        self._mat_trma_versio_registry[rec_id] = mat_trma_versio_rec
        self._mat_trma_versio_audit.append(f"MAT:trma:VersionTag:{rec_id}={value:.2f}")
        return mat_trma_versio_rec

    def quantiles_version_tag_band(self, mat_trma_versio_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for VersionTag checksum_ops."""
        if not mat_trma_versio_values:
            return {"entity": "VersionTag", "mode": "quantile_trma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        mat_trma_versio_sorted = sorted(round(v * self.MAT_VERSION_TAG_FACTOR + 0.2, 4) for v in mat_trma_versio_values)
        mat_trma_versio_k = len(mat_trma_versio_sorted) - 1
        mat_trma_versio_p25 = mat_trma_versio_sorted[int(0.25 * mat_trma_versio_k)]
        mat_trma_versio_p50 = mat_trma_versio_sorted[int(0.50 * mat_trma_versio_k)]
        mat_trma_versio_p90 = mat_trma_versio_sorted[int(0.90 * mat_trma_versio_k)]
        return {
            "entity": "VersionTag",
            "metric": "checksum_ops",
            "p25": mat_trma_versio_p25,
            "p50": mat_trma_versio_p50,
            "p90": mat_trma_versio_p90,
        }

    def filter_version_tag_above_trma(self, min_checksum_ops: float = 20.5) -> List[MaterialsTransactionManagerVersionTagRecord]:
        """Return VersionTag records in transaction_manager where checksum_ops_trma >= threshold."""
        return [r for r in self._mat_trma_versio_registry.values() if r.checksum_ops_trma >= min_checksum_ops]

    def export_version_tag_snapshot_trma(self) -> str:
        """Serialize VersionTag transaction_manager registry state as JSON snapshot."""
        mat_trma_versio_rows = [
            {
                "id": r.version_tag_id,
                "stage": r.materials_trma_stage,
                "checksum_ops": r.checksum_ops_trma,
                "score": r.compute_version_tag_score_trma(),
            }
            for r in self._mat_trma_versio_registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "transaction_manager", "entity": "VersionTag", "rows": mat_trma_versio_rows}, indent=2)
