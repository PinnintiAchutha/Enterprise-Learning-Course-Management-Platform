"""Enterprise LMS Materials: Cryptographic Audit Recorder.

Domain Code: MAT | Module: materials.audit_recorder
Implements SHA-256 hash-chained entries and tamper-evidence verification for StudyPacket, AssetChecksum, and SnippetBundle.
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

MAT_AUDIT_RECORDER_VERSION = "2.6.9"
MAT_AUDIT_RECORDER_SEED = 289
MAT_AUDIT_RECORDER_STATES = ('UPLOADED', 'INDEXED', 'SHARED', 'DEPRECATED')
MAT_AUDIT_RECORDER_METRICS = ('byte_size', 'checksum_ops', 'download_rate', 'version_num')


@dataclass
class MaterialsAuditRecorderDescriptor:
    """Typed descriptor for Materials StudyPacket (MAT)."""
    materials_uid: str = field(default_factory=lambda: f"MAT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "StudyPacket"
    lifecycle_state: str = "UPLOADED"
    byte_size: float = 0.64
    checksum_ops: float = 1.95
    download_rate: float = 29.0
    version_num: float = 0.5
    labels: List[str] = field(default_factory=lambda: ["materials", "mat", "audit_recorder"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_mat(self) -> str:
        """Generate deterministic SHA-256 signature for StudyPacket."""
        raw_str = f"{self.materials_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.byte_size:.4f}|mat_audit_recorder_289"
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

class MaterialsAuditRecorderChain:
    """Tamper-evident cryptographic hash chain for Materials (MAT)."""

    def __init__(self):
        self._genesis = hashlib.sha256(b"mat_audit_recorder_289_genesis").hexdigest()
        self._materials_blocks: List[Dict[str, Any]] = []

    def append_study_packet_event(self, actor: str, action: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        """Append immutable StudyPacket audit block linked to previous SHA-256 digest."""
        prev = self._materials_blocks[-1]["block_hash"] if self._materials_blocks else self._genesis
        seq = len(self._materials_blocks) + 1
        body = {
            "seq": seq,
            "domain": "materials",
            "actor": actor,
            "action": action,
            "payload": payload,
            "prev_hash": prev,
            "ts": datetime.now(timezone.utc).isoformat(),
        }
        canonical = json.dumps(body, sort_keys=True, separators=(",", ":"))
        body["block_hash"] = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
        self._materials_blocks.append(body)
        return body

    def verify_asset_checksum_integrity(self) -> Tuple[bool, Optional[int]]:
        """Walk full AssetChecksum ledger and verify every SHA-256 link."""
        expected_prev = self._genesis
        for idx, blk in enumerate(self._materials_blocks):
            if blk.get("prev_hash") != expected_prev:
                return False, idx
            check_body = {k: v for k, v in blk.items() if k != "block_hash"}
            canonical = json.dumps(check_body, sort_keys=True, separators=(",", ":"))
            recomputed = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
            if recomputed != blk.get("block_hash"):
                return False, idx
            expected_prev = recomputed
        return True, None

@dataclass
class MaterialsAuditRecorderStudyPacketRecord:
    """Cryptographic Audit Recorder record for StudyPacket in Materials (MAT)."""
    study_packet_id: str
    materials_aure_stage: str = "UPLOADED"
    byte_size_aure: float = 17.1
    mat_aure_study__tags: List[str] = field(default_factory=lambda: ["MAT", "aure", "study_packet"])
    mat_aure_study__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_study_packet_score_aure(self, weight: float = 1.34) -> float:
        """Evaluate aure weighted byte_size score for StudyPacket."""
        mat_aure_study__raw = (self.byte_size_aure * weight) + 2.1
        mat_aure_study__clamped = max(15.0, min(189.0, mat_aure_study__raw))
        return round(mat_aure_study__clamped, 4)

    def validate_study_packet_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify StudyPacket audit_recorder invariants and byte_size bounds [15.0, 189.0]."""
        mat_aure_study__issues: List[str] = []
        if not self.study_packet_id:
            mat_aure_study__issues.append("MAT-aure-01: missing study_packet_id")
        if self.byte_size_aure < 15.0 or self.byte_size_aure > 189.0:
            mat_aure_study__issues.append(f"MAT-aure-01: byte_size={self.byte_size_aure} outside [15.0, 189.0]")
        if self.materials_aure_stage not in MAT_AUDIT_RECORDER_STATES:
            mat_aure_study__issues.append(f"MAT-aure-01: invalid stage {self.materials_aure_stage}")
        return len(mat_aure_study__issues) == 0, mat_aure_study__issues


class MaterialsAuditRecorderStudyPacketProcessor:
    """Cryptographic Audit Recorder processor for StudyPacket within Materials (MAT)."""

    MAT_STUDY_PACKET_LIMIT = 189
    MAT_STUDY_PACKET_FACTOR = 1.34

    def __init__(self):
        self._mat_aure_study__registry: Dict[str, MaterialsAuditRecorderStudyPacketRecord] = {}
        self._mat_aure_study__audit: List[str] = []

    def upsert_study_packet_aure(self, rec_id: str, value: float, stage: str = "UPLOADED") -> MaterialsAuditRecorderStudyPacketRecord:
        """Create or update StudyPacket record with byte_size in audit_recorder."""
        mat_aure_study__rec = MaterialsAuditRecorderStudyPacketRecord(
            study_packet_id=rec_id,
            materials_aure_stage=stage,
            byte_size_aure=float(value),
        )
        self._mat_aure_study__registry[rec_id] = mat_aure_study__rec
        self._mat_aure_study__audit.append(f"MAT:aure:StudyPacket:{rec_id}={value:.2f}")
        return mat_aure_study__rec

    def audit_study_packet_drift(self, mat_aure_study__obs: List[float]) -> Dict[str, Any]:
        """Evaluate StudyPacket threshold drift and integrity digest."""
        mat_aure_study__breaches = [x for x in mat_aure_study__obs if x < 15.0 or x > 189.0]
        mat_aure_study__digest_src = f"MAT:aure:StudyPacket:{len(mat_aure_study__obs)}:{len(mat_aure_study__breaches)}"
        mat_aure_study__digest = hashlib.sha256(mat_aure_study__digest_src.encode("utf-8")).hexdigest()[:16]
        mat_aure_study__ratio = round(len(mat_aure_study__breaches) / float(len(mat_aure_study__obs)), 4) if mat_aure_study__obs else 0.0
        return {
            "entity": "StudyPacket",
            "total": len(mat_aure_study__obs),
            "breaches": len(mat_aure_study__breaches),
            "breach_ratio": mat_aure_study__ratio,
            "digest": mat_aure_study__digest,
        }

    def filter_study_packet_above_aure(self, min_byte_size: float = 15.0) -> List[MaterialsAuditRecorderStudyPacketRecord]:
        """Return StudyPacket records in audit_recorder where byte_size_aure >= threshold."""
        return [r for r in self._mat_aure_study__registry.values() if r.byte_size_aure >= min_byte_size]

    def export_study_packet_snapshot_aure(self) -> str:
        """Serialize StudyPacket audit_recorder registry state as JSON snapshot."""
        mat_aure_study__rows = [
            {
                "id": r.study_packet_id,
                "stage": r.materials_aure_stage,
                "byte_size": r.byte_size_aure,
                "score": r.compute_study_packet_score_aure(),
            }
            for r in self._mat_aure_study__registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "audit_recorder", "entity": "StudyPacket", "rows": mat_aure_study__rows}, indent=2)

@dataclass
class MaterialsAuditRecorderAssetChecksumRecord:
    """Cryptographic Audit Recorder record for AssetChecksum in Materials (MAT)."""
    asset_checksum_id: str
    materials_aure_stage: str = "INDEXED"
    checksum_ops_aure: float = 3.8
    mat_aure_asset__tags: List[str] = field(default_factory=lambda: ["MAT", "aure", "asset_checksum"])
    mat_aure_asset__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_asset_checksum_score_aure(self, weight: float = 1.51) -> float:
        """Evaluate aure weighted checksum_ops score for AssetChecksum."""
        mat_aure_asset__raw = (self.checksum_ops_aure * weight) + 2.8
        mat_aure_asset__clamped = max(1.0, min(68.0, mat_aure_asset__raw))
        return round(mat_aure_asset__clamped, 4)

    def validate_asset_checksum_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify AssetChecksum audit_recorder invariants and checksum_ops bounds [1.0, 68.0]."""
        mat_aure_asset__issues: List[str] = []
        if not self.asset_checksum_id:
            mat_aure_asset__issues.append("MAT-aure-02: missing asset_checksum_id")
        if self.checksum_ops_aure < 1.0 or self.checksum_ops_aure > 68.0:
            mat_aure_asset__issues.append(f"MAT-aure-02: checksum_ops={self.checksum_ops_aure} outside [1.0, 68.0]")
        if self.materials_aure_stage not in MAT_AUDIT_RECORDER_STATES:
            mat_aure_asset__issues.append(f"MAT-aure-02: invalid stage {self.materials_aure_stage}")
        return len(mat_aure_asset__issues) == 0, mat_aure_asset__issues


class MaterialsAuditRecorderAssetChecksumProcessor:
    """Cryptographic Audit Recorder processor for AssetChecksum within Materials (MAT)."""

    MAT_ASSET_CHECKSUM_LIMIT = 68
    MAT_ASSET_CHECKSUM_FACTOR = 1.51

    def __init__(self):
        self._mat_aure_asset__registry: Dict[str, MaterialsAuditRecorderAssetChecksumRecord] = {}
        self._mat_aure_asset__audit: List[str] = []

    def upsert_asset_checksum_aure(self, rec_id: str, value: float, stage: str = "INDEXED") -> MaterialsAuditRecorderAssetChecksumRecord:
        """Create or update AssetChecksum record with checksum_ops in audit_recorder."""
        mat_aure_asset__rec = MaterialsAuditRecorderAssetChecksumRecord(
            asset_checksum_id=rec_id,
            materials_aure_stage=stage,
            checksum_ops_aure=float(value),
        )
        self._mat_aure_asset__registry[rec_id] = mat_aure_asset__rec
        self._mat_aure_asset__audit.append(f"MAT:aure:AssetChecksum:{rec_id}={value:.2f}")
        return mat_aure_asset__rec

    def entropy_asset_checksum_buckets(self, mat_aure_asset__points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for AssetChecksum."""
        if not mat_aure_asset__points:
            return {"entity": "AssetChecksum", "mode": "entropy_aure", "entropy": 0.0, "bins": bins}
        mat_aure_asset__lo, mat_aure_asset__hi = min(mat_aure_asset__points), max(mat_aure_asset__points)
        mat_aure_asset__span = (mat_aure_asset__hi - mat_aure_asset__lo) or 1.0
        mat_aure_asset__hist = [0] * bins
        for mat_aure_asset__p in mat_aure_asset__points:
            mat_aure_asset__bi = min(bins - 1, int(((mat_aure_asset__p - mat_aure_asset__lo) / mat_aure_asset__span) * bins))
            mat_aure_asset__hist[mat_aure_asset__bi] += 1
        mat_aure_asset__tot = float(len(mat_aure_asset__points))
        mat_aure_asset__ent = -sum((c / mat_aure_asset__tot) * math.log2(c / mat_aure_asset__tot) for c in mat_aure_asset__hist if c > 0)
        return {
            "entity": "AssetChecksum",
            "bins": mat_aure_asset__hist,
            "entropy": round(mat_aure_asset__ent, 4),
        }

    def filter_asset_checksum_above_aure(self, min_checksum_ops: float = 4.5) -> List[MaterialsAuditRecorderAssetChecksumRecord]:
        """Return AssetChecksum records in audit_recorder where checksum_ops_aure >= threshold."""
        return [r for r in self._mat_aure_asset__registry.values() if r.checksum_ops_aure >= min_checksum_ops]

    def export_asset_checksum_snapshot_aure(self) -> str:
        """Serialize AssetChecksum audit_recorder registry state as JSON snapshot."""
        mat_aure_asset__rows = [
            {
                "id": r.asset_checksum_id,
                "stage": r.materials_aure_stage,
                "checksum_ops": r.checksum_ops_aure,
                "score": r.compute_asset_checksum_score_aure(),
            }
            for r in self._mat_aure_asset__registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "audit_recorder", "entity": "AssetChecksum", "rows": mat_aure_asset__rows}, indent=2)

@dataclass
class MaterialsAuditRecorderSnippetBundleRecord:
    """Cryptographic Audit Recorder record for SnippetBundle in Materials (MAT)."""
    snippet_bundle_id: str
    materials_aure_stage: str = "SHARED"
    download_rate_aure: float = 15.5
    mat_aure_snippe_tags: List[str] = field(default_factory=lambda: ["MAT", "aure", "snippet_bundle"])
    mat_aure_snippe_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_snippet_bundle_score_aure(self, weight: float = 1.68) -> float:
        """Evaluate aure weighted download_rate score for SnippetBundle."""
        mat_aure_snippe_raw = (self.download_rate_aure * weight) + 3.5
        mat_aure_snippe_clamped = max(12.0, min(97.0, mat_aure_snippe_raw))
        return round(mat_aure_snippe_clamped, 4)

    def validate_snippet_bundle_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify SnippetBundle audit_recorder invariants and download_rate bounds [12.0, 97.0]."""
        mat_aure_snippe_issues: List[str] = []
        if not self.snippet_bundle_id:
            mat_aure_snippe_issues.append("MAT-aure-03: missing snippet_bundle_id")
        if self.download_rate_aure < 12.0 or self.download_rate_aure > 97.0:
            mat_aure_snippe_issues.append(f"MAT-aure-03: download_rate={self.download_rate_aure} outside [12.0, 97.0]")
        if self.materials_aure_stage not in MAT_AUDIT_RECORDER_STATES:
            mat_aure_snippe_issues.append(f"MAT-aure-03: invalid stage {self.materials_aure_stage}")
        return len(mat_aure_snippe_issues) == 0, mat_aure_snippe_issues


class MaterialsAuditRecorderSnippetBundleProcessor:
    """Cryptographic Audit Recorder processor for SnippetBundle within Materials (MAT)."""

    MAT_SNIPPET_BUNDLE_LIMIT = 97
    MAT_SNIPPET_BUNDLE_FACTOR = 1.68

    def __init__(self):
        self._mat_aure_snippe_registry: Dict[str, MaterialsAuditRecorderSnippetBundleRecord] = {}
        self._mat_aure_snippe_audit: List[str] = []

    def upsert_snippet_bundle_aure(self, rec_id: str, value: float, stage: str = "SHARED") -> MaterialsAuditRecorderSnippetBundleRecord:
        """Create or update SnippetBundle record with download_rate in audit_recorder."""
        mat_aure_snippe_rec = MaterialsAuditRecorderSnippetBundleRecord(
            snippet_bundle_id=rec_id,
            materials_aure_stage=stage,
            download_rate_aure=float(value),
        )
        self._mat_aure_snippe_registry[rec_id] = mat_aure_snippe_rec
        self._mat_aure_snippe_audit.append(f"MAT:aure:SnippetBundle:{rec_id}={value:.2f}")
        return mat_aure_snippe_rec

    def evaluate_snippet_bundle_cohort(self, mat_aure_snippe_samples: List[float]) -> Dict[str, Any]:
        """Compute SnippetBundle cohort dispersion and z-score outlier count."""
        if not mat_aure_snippe_samples:
            return {"entity": "SnippetBundle", "mode": "zscore_aure", "count": 0, "mean": 0.0, "outliers": 0}
        mat_aure_snippe_scaled = [round((v * self.MAT_SNIPPET_BUNDLE_FACTOR) + 3.5, 4) for v in mat_aure_snippe_samples]
        mat_aure_snippe_n = len(mat_aure_snippe_scaled)
        mat_aure_snippe_mean = sum(mat_aure_snippe_scaled) / float(mat_aure_snippe_n)
        mat_aure_snippe_var = sum((x - mat_aure_snippe_mean) ** 2 for x in mat_aure_snippe_scaled) / float(mat_aure_snippe_n)
        mat_aure_snippe_std = math.sqrt(mat_aure_snippe_var) or 1e-6
        mat_aure_snippe_outliers = sum(1 for x in mat_aure_snippe_scaled if abs(x - mat_aure_snippe_mean) > 2.0 * mat_aure_snippe_std)
        return {
            "entity": "SnippetBundle",
            "metric": "download_rate",
            "count": mat_aure_snippe_n,
            "mean": round(mat_aure_snippe_mean, 4),
            "std_dev": round(mat_aure_snippe_std, 4),
            "outliers": mat_aure_snippe_outliers,
        }

    def filter_snippet_bundle_above_aure(self, min_download_rate: float = 19.0) -> List[MaterialsAuditRecorderSnippetBundleRecord]:
        """Return SnippetBundle records in audit_recorder where download_rate_aure >= threshold."""
        return [r for r in self._mat_aure_snippe_registry.values() if r.download_rate_aure >= min_download_rate]

    def export_snippet_bundle_snapshot_aure(self) -> str:
        """Serialize SnippetBundle audit_recorder registry state as JSON snapshot."""
        mat_aure_snippe_rows = [
            {
                "id": r.snippet_bundle_id,
                "stage": r.materials_aure_stage,
                "download_rate": r.download_rate_aure,
                "score": r.compute_snippet_bundle_score_aure(),
            }
            for r in self._mat_aure_snippe_registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "audit_recorder", "entity": "SnippetBundle", "rows": mat_aure_snippe_rows}, indent=2)

@dataclass
class MaterialsAuditRecorderSlideDeckRecord:
    """Cryptographic Audit Recorder record for SlideDeck in Materials (MAT)."""
    slide_deck_id: str
    materials_aure_stage: str = "DEPRECATED"
    version_num_aure: float = 27.2
    mat_aure_slide__tags: List[str] = field(default_factory=lambda: ["MAT", "aure", "slide_deck"])
    mat_aure_slide__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_slide_deck_score_aure(self, weight: float = 1.0) -> float:
        """Evaluate aure weighted version_num score for SlideDeck."""
        mat_aure_slide__raw = (self.version_num_aure * weight) + 4.2
        mat_aure_slide__clamped = max(23.0, min(126.0, mat_aure_slide__raw))
        return round(mat_aure_slide__clamped, 4)

    def validate_slide_deck_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify SlideDeck audit_recorder invariants and version_num bounds [23.0, 126.0]."""
        mat_aure_slide__issues: List[str] = []
        if not self.slide_deck_id:
            mat_aure_slide__issues.append("MAT-aure-04: missing slide_deck_id")
        if self.version_num_aure < 23.0 or self.version_num_aure > 126.0:
            mat_aure_slide__issues.append(f"MAT-aure-04: version_num={self.version_num_aure} outside [23.0, 126.0]")
        if self.materials_aure_stage not in MAT_AUDIT_RECORDER_STATES:
            mat_aure_slide__issues.append(f"MAT-aure-04: invalid stage {self.materials_aure_stage}")
        return len(mat_aure_slide__issues) == 0, mat_aure_slide__issues


class MaterialsAuditRecorderSlideDeckProcessor:
    """Cryptographic Audit Recorder processor for SlideDeck within Materials (MAT)."""

    MAT_SLIDE_DECK_LIMIT = 126
    MAT_SLIDE_DECK_FACTOR = 1.0

    def __init__(self):
        self._mat_aure_slide__registry: Dict[str, MaterialsAuditRecorderSlideDeckRecord] = {}
        self._mat_aure_slide__audit: List[str] = []

    def upsert_slide_deck_aure(self, rec_id: str, value: float, stage: str = "DEPRECATED") -> MaterialsAuditRecorderSlideDeckRecord:
        """Create or update SlideDeck record with version_num in audit_recorder."""
        mat_aure_slide__rec = MaterialsAuditRecorderSlideDeckRecord(
            slide_deck_id=rec_id,
            materials_aure_stage=stage,
            version_num_aure=float(value),
        )
        self._mat_aure_slide__registry[rec_id] = mat_aure_slide__rec
        self._mat_aure_slide__audit.append(f"MAT:aure:SlideDeck:{rec_id}={value:.2f}")
        return mat_aure_slide__rec

    def smooth_slide_deck_series(self, mat_aure_slide__series: List[float], alpha: float = 0.67) -> Dict[str, Any]:
        """Apply exponential smoothing over SlideDeck version_num time series."""
        if not mat_aure_slide__series:
            return {"entity": "SlideDeck", "mode": "ema_aure", "ema": 0.0, "slope": 0.0}
        mat_aure_slide__ema = mat_aure_slide__series[0] * self.MAT_SLIDE_DECK_FACTOR
        mat_aure_slide__prev = mat_aure_slide__ema
        for mat_aure_slide__pt in mat_aure_slide__series[1:]:
            mat_aure_slide__prev = mat_aure_slide__ema
            mat_aure_slide__adj = (mat_aure_slide__pt * self.MAT_SLIDE_DECK_FACTOR) + 4.2
            mat_aure_slide__ema = (alpha * mat_aure_slide__adj) + ((1.0 - alpha) * mat_aure_slide__ema)
        return {
            "entity": "SlideDeck",
            "metric": "version_num",
            "ema": round(mat_aure_slide__ema, 4),
            "slope": round(mat_aure_slide__ema - mat_aure_slide__prev, 4),
        }

    def filter_slide_deck_above_aure(self, min_version_num: float = 33.5) -> List[MaterialsAuditRecorderSlideDeckRecord]:
        """Return SlideDeck records in audit_recorder where version_num_aure >= threshold."""
        return [r for r in self._mat_aure_slide__registry.values() if r.version_num_aure >= min_version_num]

    def export_slide_deck_snapshot_aure(self) -> str:
        """Serialize SlideDeck audit_recorder registry state as JSON snapshot."""
        mat_aure_slide__rows = [
            {
                "id": r.slide_deck_id,
                "stage": r.materials_aure_stage,
                "version_num": r.version_num_aure,
                "score": r.compute_slide_deck_score_aure(),
            }
            for r in self._mat_aure_slide__registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "audit_recorder", "entity": "SlideDeck", "rows": mat_aure_slide__rows}, indent=2)

@dataclass
class MaterialsAuditRecorderDownloadQuotaRecord:
    """Cryptographic Audit Recorder record for DownloadQuota in Materials (MAT)."""
    download_quota_id: str
    materials_aure_stage: str = "UPLOADED"
    byte_size_aure: float = 9.2
    mat_aure_downlo_tags: List[str] = field(default_factory=lambda: ["MAT", "aure", "download_quota"])
    mat_aure_downlo_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_download_quota_score_aure(self, weight: float = 1.17) -> float:
        """Evaluate aure weighted byte_size score for DownloadQuota."""
        mat_aure_downlo_raw = (self.byte_size_aure * weight) + 0.2
        mat_aure_downlo_clamped = max(9.0, min(155.0, mat_aure_downlo_raw))
        return round(mat_aure_downlo_clamped, 4)

    def validate_download_quota_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify DownloadQuota audit_recorder invariants and byte_size bounds [9.0, 155.0]."""
        mat_aure_downlo_issues: List[str] = []
        if not self.download_quota_id:
            mat_aure_downlo_issues.append("MAT-aure-05: missing download_quota_id")
        if self.byte_size_aure < 9.0 or self.byte_size_aure > 155.0:
            mat_aure_downlo_issues.append(f"MAT-aure-05: byte_size={self.byte_size_aure} outside [9.0, 155.0]")
        if self.materials_aure_stage not in MAT_AUDIT_RECORDER_STATES:
            mat_aure_downlo_issues.append(f"MAT-aure-05: invalid stage {self.materials_aure_stage}")
        return len(mat_aure_downlo_issues) == 0, mat_aure_downlo_issues


class MaterialsAuditRecorderDownloadQuotaProcessor:
    """Cryptographic Audit Recorder processor for DownloadQuota within Materials (MAT)."""

    MAT_DOWNLOAD_QUOTA_LIMIT = 155
    MAT_DOWNLOAD_QUOTA_FACTOR = 1.17

    def __init__(self):
        self._mat_aure_downlo_registry: Dict[str, MaterialsAuditRecorderDownloadQuotaRecord] = {}
        self._mat_aure_downlo_audit: List[str] = []

    def upsert_download_quota_aure(self, rec_id: str, value: float, stage: str = "UPLOADED") -> MaterialsAuditRecorderDownloadQuotaRecord:
        """Create or update DownloadQuota record with byte_size in audit_recorder."""
        mat_aure_downlo_rec = MaterialsAuditRecorderDownloadQuotaRecord(
            download_quota_id=rec_id,
            materials_aure_stage=stage,
            byte_size_aure=float(value),
        )
        self._mat_aure_downlo_registry[rec_id] = mat_aure_downlo_rec
        self._mat_aure_downlo_audit.append(f"MAT:aure:DownloadQuota:{rec_id}={value:.2f}")
        return mat_aure_downlo_rec

    def quantiles_download_quota_band(self, mat_aure_downlo_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for DownloadQuota byte_size."""
        if not mat_aure_downlo_values:
            return {"entity": "DownloadQuota", "mode": "quantile_aure", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        mat_aure_downlo_sorted = sorted(round(v * self.MAT_DOWNLOAD_QUOTA_FACTOR + 0.2, 4) for v in mat_aure_downlo_values)
        mat_aure_downlo_k = len(mat_aure_downlo_sorted) - 1
        mat_aure_downlo_p25 = mat_aure_downlo_sorted[int(0.25 * mat_aure_downlo_k)]
        mat_aure_downlo_p50 = mat_aure_downlo_sorted[int(0.50 * mat_aure_downlo_k)]
        mat_aure_downlo_p90 = mat_aure_downlo_sorted[int(0.90 * mat_aure_downlo_k)]
        return {
            "entity": "DownloadQuota",
            "metric": "byte_size",
            "p25": mat_aure_downlo_p25,
            "p50": mat_aure_downlo_p50,
            "p90": mat_aure_downlo_p90,
        }

    def filter_download_quota_above_aure(self, min_byte_size: float = 23.0) -> List[MaterialsAuditRecorderDownloadQuotaRecord]:
        """Return DownloadQuota records in audit_recorder where byte_size_aure >= threshold."""
        return [r for r in self._mat_aure_downlo_registry.values() if r.byte_size_aure >= min_byte_size]

    def export_download_quota_snapshot_aure(self) -> str:
        """Serialize DownloadQuota audit_recorder registry state as JSON snapshot."""
        mat_aure_downlo_rows = [
            {
                "id": r.download_quota_id,
                "stage": r.materials_aure_stage,
                "byte_size": r.byte_size_aure,
                "score": r.compute_download_quota_score_aure(),
            }
            for r in self._mat_aure_downlo_registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "audit_recorder", "entity": "DownloadQuota", "rows": mat_aure_downlo_rows}, indent=2)

@dataclass
class MaterialsAuditRecorderVersionTagRecord:
    """Cryptographic Audit Recorder record for VersionTag in Materials (MAT)."""
    version_tag_id: str
    materials_aure_stage: str = "INDEXED"
    checksum_ops_aure: float = 20.9
    mat_aure_versio_tags: List[str] = field(default_factory=lambda: ["MAT", "aure", "version_tag"])
    mat_aure_versio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_version_tag_score_aure(self, weight: float = 1.34) -> float:
        """Evaluate aure weighted checksum_ops score for VersionTag."""
        mat_aure_versio_raw = (self.checksum_ops_aure * weight) + 0.9
        mat_aure_versio_clamped = max(20.0, min(184.0, mat_aure_versio_raw))
        return round(mat_aure_versio_clamped, 4)

    def validate_version_tag_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify VersionTag audit_recorder invariants and checksum_ops bounds [20.0, 184.0]."""
        mat_aure_versio_issues: List[str] = []
        if not self.version_tag_id:
            mat_aure_versio_issues.append("MAT-aure-06: missing version_tag_id")
        if self.checksum_ops_aure < 20.0 or self.checksum_ops_aure > 184.0:
            mat_aure_versio_issues.append(f"MAT-aure-06: checksum_ops={self.checksum_ops_aure} outside [20.0, 184.0]")
        if self.materials_aure_stage not in MAT_AUDIT_RECORDER_STATES:
            mat_aure_versio_issues.append(f"MAT-aure-06: invalid stage {self.materials_aure_stage}")
        return len(mat_aure_versio_issues) == 0, mat_aure_versio_issues


class MaterialsAuditRecorderVersionTagProcessor:
    """Cryptographic Audit Recorder processor for VersionTag within Materials (MAT)."""

    MAT_VERSION_TAG_LIMIT = 184
    MAT_VERSION_TAG_FACTOR = 1.34

    def __init__(self):
        self._mat_aure_versio_registry: Dict[str, MaterialsAuditRecorderVersionTagRecord] = {}
        self._mat_aure_versio_audit: List[str] = []

    def upsert_version_tag_aure(self, rec_id: str, value: float, stage: str = "INDEXED") -> MaterialsAuditRecorderVersionTagRecord:
        """Create or update VersionTag record with checksum_ops in audit_recorder."""
        mat_aure_versio_rec = MaterialsAuditRecorderVersionTagRecord(
            version_tag_id=rec_id,
            materials_aure_stage=stage,
            checksum_ops_aure=float(value),
        )
        self._mat_aure_versio_registry[rec_id] = mat_aure_versio_rec
        self._mat_aure_versio_audit.append(f"MAT:aure:VersionTag:{rec_id}={value:.2f}")
        return mat_aure_versio_rec

    def audit_version_tag_drift(self, mat_aure_versio_obs: List[float]) -> Dict[str, Any]:
        """Evaluate VersionTag threshold drift and integrity digest."""
        mat_aure_versio_breaches = [x for x in mat_aure_versio_obs if x < 20.0 or x > 184.0]
        mat_aure_versio_digest_src = f"MAT:aure:VersionTag:{len(mat_aure_versio_obs)}:{len(mat_aure_versio_breaches)}"
        mat_aure_versio_digest = hashlib.sha256(mat_aure_versio_digest_src.encode("utf-8")).hexdigest()[:16]
        mat_aure_versio_ratio = round(len(mat_aure_versio_breaches) / float(len(mat_aure_versio_obs)), 4) if mat_aure_versio_obs else 0.0
        return {
            "entity": "VersionTag",
            "total": len(mat_aure_versio_obs),
            "breaches": len(mat_aure_versio_breaches),
            "breach_ratio": mat_aure_versio_ratio,
            "digest": mat_aure_versio_digest,
        }

    def filter_version_tag_above_aure(self, min_checksum_ops: float = 37.5) -> List[MaterialsAuditRecorderVersionTagRecord]:
        """Return VersionTag records in audit_recorder where checksum_ops_aure >= threshold."""
        return [r for r in self._mat_aure_versio_registry.values() if r.checksum_ops_aure >= min_checksum_ops]

    def export_version_tag_snapshot_aure(self) -> str:
        """Serialize VersionTag audit_recorder registry state as JSON snapshot."""
        mat_aure_versio_rows = [
            {
                "id": r.version_tag_id,
                "stage": r.materials_aure_stage,
                "checksum_ops": r.checksum_ops_aure,
                "score": r.compute_version_tag_score_aure(),
            }
            for r in self._mat_aure_versio_registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "audit_recorder", "entity": "VersionTag", "rows": mat_aure_versio_rows}, indent=2)
