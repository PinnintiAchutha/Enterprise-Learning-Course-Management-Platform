"""Enterprise LMS Materials: Finite State Machine Engine.

Domain Code: MAT | Module: materials.workflow_state_machine
Implements deterministic state transitions, guard predicates, and history for StudyPacket, AssetChecksum, and SnippetBundle.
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

MAT_WORKFLOW_STATE_MACHINE_VERSION = "2.6.5"
MAT_WORKFLOW_STATE_MACHINE_SEED = 345
MAT_WORKFLOW_STATE_MACHINE_STATES = ('UPLOADED', 'INDEXED', 'SHARED', 'DEPRECATED')
MAT_WORKFLOW_STATE_MACHINE_METRICS = ('byte_size', 'checksum_ops', 'download_rate', 'version_num')


@dataclass
class MaterialsWorkflowStateMachineDescriptor:
    """Typed descriptor for Materials StudyPacket (MAT)."""
    materials_uid: str = field(default_factory=lambda: f"MAT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "StudyPacket"
    lifecycle_state: str = "UPLOADED"
    byte_size: float = 0.7
    checksum_ops: float = 1.75
    download_rate: float = 85.0
    version_num: float = 1.0
    labels: List[str] = field(default_factory=lambda: ["materials", "mat", "workflow_state_machine"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_mat(self) -> str:
        """Generate deterministic SHA-256 signature for StudyPacket."""
        raw_str = f"{self.materials_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.byte_size:.4f}|mat_workflow_state_machine_345"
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

class MaterialsWorkflowStateMachineMachine:
    """Deterministic finite state machine for Materials (MAT)."""

    TRANSITIONS_MAT: Dict[str, Set[str]] = {
        "UPLOADED": {"INDEXED", "DEPRECATED"},
        "INDEXED": {"SHARED", "DEPRECATED"},
        "SHARED": {"DEPRECATED", "INDEXED"},
        "DEPRECATED": set(),
    }

    def __init__(self):
        self._materials_states: Dict[str, str] = {}
        self._materials_history: Dict[str, List[Tuple[str, str, str]]] = defaultdict(list)
        self._guards: Dict[Tuple[str, str], Callable[[Dict[str, Any]], bool]] = {}

    def register_study_packet_guard(self, src: str, dst: str, fn: Callable[[Dict[str, Any]], bool]) -> None:
        self._guards[(src, dst)] = fn

    def transition_asset_checksum(self, entity_id: str, target_state: str, context: Optional[Dict[str, Any]] = None) -> Tuple[bool, str]:
        """Attempt guarded transition for AssetChecksum to target_state."""
        current = self._materials_states.get(entity_id, "UPLOADED")
        allowed = self.TRANSITIONS_MAT.get(current, set())
        if target_state not in allowed:
            return False, f"Disallowed materials transition {current} -> {target_state}"
        guard = self._guards.get((current, target_state))
        if guard and not guard(context or {}):
            return False, f"Guard blocked materials transition {current} -> {target_state}"
        self._materials_states[entity_id] = target_state
        self._materials_history[entity_id].append((current, target_state, datetime.now(timezone.utc).isoformat()))
        return True, target_state

@dataclass
class MaterialsWorkflowStateMachineStudyPacketRecord:
    """Finite State Machine Engine record for StudyPacket in Materials (MAT)."""
    study_packet_id: str
    materials_wostma_stage: str = "UPLOADED"
    byte_size_wostma: float = 21.1
    mat_wostma_study__tags: List[str] = field(default_factory=lambda: ["MAT", "wostma", "study_packet"])
    mat_wostma_study__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_study_packet_score_wostma(self, weight: float = 1.05) -> float:
        """Evaluate wostma weighted byte_size score for StudyPacket."""
        mat_wostma_study__raw = (self.byte_size_wostma * weight) + 0.1
        mat_wostma_study__clamped = max(21.0, min(95.0, mat_wostma_study__raw))
        return round(mat_wostma_study__clamped, 4)

    def validate_study_packet_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify StudyPacket workflow_state_machine invariants and byte_size bounds [21.0, 95.0]."""
        mat_wostma_study__issues: List[str] = []
        if not self.study_packet_id:
            mat_wostma_study__issues.append("MAT-wostma-01: missing study_packet_id")
        if self.byte_size_wostma < 21.0 or self.byte_size_wostma > 95.0:
            mat_wostma_study__issues.append(f"MAT-wostma-01: byte_size={self.byte_size_wostma} outside [21.0, 95.0]")
        if self.materials_wostma_stage not in MAT_WORKFLOW_STATE_MACHINE_STATES:
            mat_wostma_study__issues.append(f"MAT-wostma-01: invalid stage {self.materials_wostma_stage}")
        return len(mat_wostma_study__issues) == 0, mat_wostma_study__issues


class MaterialsWorkflowStateMachineStudyPacketProcessor:
    """Finite State Machine Engine processor for StudyPacket within Materials (MAT)."""

    MAT_STUDY_PACKET_LIMIT = 95
    MAT_STUDY_PACKET_FACTOR = 1.05

    def __init__(self):
        self._mat_wostma_study__registry: Dict[str, MaterialsWorkflowStateMachineStudyPacketRecord] = {}
        self._mat_wostma_study__audit: List[str] = []

    def upsert_study_packet_wostma(self, rec_id: str, value: float, stage: str = "UPLOADED") -> MaterialsWorkflowStateMachineStudyPacketRecord:
        """Create or update StudyPacket record with byte_size in workflow_state_machine."""
        mat_wostma_study__rec = MaterialsWorkflowStateMachineStudyPacketRecord(
            study_packet_id=rec_id,
            materials_wostma_stage=stage,
            byte_size_wostma=float(value),
        )
        self._mat_wostma_study__registry[rec_id] = mat_wostma_study__rec
        self._mat_wostma_study__audit.append(f"MAT:wostma:StudyPacket:{rec_id}={value:.2f}")
        return mat_wostma_study__rec

    def smooth_study_packet_series(self, mat_wostma_study__series: List[float], alpha: float = 0.6) -> Dict[str, Any]:
        """Apply exponential smoothing over StudyPacket byte_size time series."""
        if not mat_wostma_study__series:
            return {"entity": "StudyPacket", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        mat_wostma_study__ema = mat_wostma_study__series[0] * self.MAT_STUDY_PACKET_FACTOR
        mat_wostma_study__prev = mat_wostma_study__ema
        for mat_wostma_study__pt in mat_wostma_study__series[1:]:
            mat_wostma_study__prev = mat_wostma_study__ema
            mat_wostma_study__adj = (mat_wostma_study__pt * self.MAT_STUDY_PACKET_FACTOR) + 0.1
            mat_wostma_study__ema = (alpha * mat_wostma_study__adj) + ((1.0 - alpha) * mat_wostma_study__ema)
        return {
            "entity": "StudyPacket",
            "metric": "byte_size",
            "ema": round(mat_wostma_study__ema, 4),
            "slope": round(mat_wostma_study__ema - mat_wostma_study__prev, 4),
        }

    def filter_study_packet_above_wostma(self, min_byte_size: float = 21.0) -> List[MaterialsWorkflowStateMachineStudyPacketRecord]:
        """Return StudyPacket records in workflow_state_machine where byte_size_wostma >= threshold."""
        return [r for r in self._mat_wostma_study__registry.values() if r.byte_size_wostma >= min_byte_size]

    def export_study_packet_snapshot_wostma(self) -> str:
        """Serialize StudyPacket workflow_state_machine registry state as JSON snapshot."""
        mat_wostma_study__rows = [
            {
                "id": r.study_packet_id,
                "stage": r.materials_wostma_stage,
                "byte_size": r.byte_size_wostma,
                "score": r.compute_study_packet_score_wostma(),
            }
            for r in self._mat_wostma_study__registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "workflow_state_machine", "entity": "StudyPacket", "rows": mat_wostma_study__rows}, indent=2)

@dataclass
class MaterialsWorkflowStateMachineAssetChecksumRecord:
    """Finite State Machine Engine record for AssetChecksum in Materials (MAT)."""
    asset_checksum_id: str
    materials_wostma_stage: str = "INDEXED"
    checksum_ops_wostma: float = 8.7
    mat_wostma_asset__tags: List[str] = field(default_factory=lambda: ["MAT", "wostma", "asset_checksum"])
    mat_wostma_asset__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_asset_checksum_score_wostma(self, weight: float = 1.22) -> float:
        """Evaluate wostma weighted checksum_ops score for AssetChecksum."""
        mat_wostma_asset__raw = (self.checksum_ops_wostma * weight) + 1.7
        mat_wostma_asset__clamped = max(7.0, min(124.0, mat_wostma_asset__raw))
        return round(mat_wostma_asset__clamped, 4)

    def validate_asset_checksum_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify AssetChecksum workflow_state_machine invariants and checksum_ops bounds [7.0, 124.0]."""
        mat_wostma_asset__issues: List[str] = []
        if not self.asset_checksum_id:
            mat_wostma_asset__issues.append("MAT-wostma-02: missing asset_checksum_id")
        if self.checksum_ops_wostma < 7.0 or self.checksum_ops_wostma > 124.0:
            mat_wostma_asset__issues.append(f"MAT-wostma-02: checksum_ops={self.checksum_ops_wostma} outside [7.0, 124.0]")
        if self.materials_wostma_stage not in MAT_WORKFLOW_STATE_MACHINE_STATES:
            mat_wostma_asset__issues.append(f"MAT-wostma-02: invalid stage {self.materials_wostma_stage}")
        return len(mat_wostma_asset__issues) == 0, mat_wostma_asset__issues


class MaterialsWorkflowStateMachineAssetChecksumProcessor:
    """Finite State Machine Engine processor for AssetChecksum within Materials (MAT)."""

    MAT_ASSET_CHECKSUM_LIMIT = 124
    MAT_ASSET_CHECKSUM_FACTOR = 1.22

    def __init__(self):
        self._mat_wostma_asset__registry: Dict[str, MaterialsWorkflowStateMachineAssetChecksumRecord] = {}
        self._mat_wostma_asset__audit: List[str] = []

    def upsert_asset_checksum_wostma(self, rec_id: str, value: float, stage: str = "INDEXED") -> MaterialsWorkflowStateMachineAssetChecksumRecord:
        """Create or update AssetChecksum record with checksum_ops in workflow_state_machine."""
        mat_wostma_asset__rec = MaterialsWorkflowStateMachineAssetChecksumRecord(
            asset_checksum_id=rec_id,
            materials_wostma_stage=stage,
            checksum_ops_wostma=float(value),
        )
        self._mat_wostma_asset__registry[rec_id] = mat_wostma_asset__rec
        self._mat_wostma_asset__audit.append(f"MAT:wostma:AssetChecksum:{rec_id}={value:.2f}")
        return mat_wostma_asset__rec

    def quantiles_asset_checksum_band(self, mat_wostma_asset__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for AssetChecksum checksum_ops."""
        if not mat_wostma_asset__values:
            return {"entity": "AssetChecksum", "mode": "quantile_wostma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        mat_wostma_asset__sorted = sorted(round(v * self.MAT_ASSET_CHECKSUM_FACTOR + 1.7, 4) for v in mat_wostma_asset__values)
        mat_wostma_asset__k = len(mat_wostma_asset__sorted) - 1
        mat_wostma_asset__p25 = mat_wostma_asset__sorted[int(0.25 * mat_wostma_asset__k)]
        mat_wostma_asset__p50 = mat_wostma_asset__sorted[int(0.50 * mat_wostma_asset__k)]
        mat_wostma_asset__p90 = mat_wostma_asset__sorted[int(0.90 * mat_wostma_asset__k)]
        return {
            "entity": "AssetChecksum",
            "metric": "checksum_ops",
            "p25": mat_wostma_asset__p25,
            "p50": mat_wostma_asset__p50,
            "p90": mat_wostma_asset__p90,
        }

    def filter_asset_checksum_above_wostma(self, min_checksum_ops: float = 10.5) -> List[MaterialsWorkflowStateMachineAssetChecksumRecord]:
        """Return AssetChecksum records in workflow_state_machine where checksum_ops_wostma >= threshold."""
        return [r for r in self._mat_wostma_asset__registry.values() if r.checksum_ops_wostma >= min_checksum_ops]

    def export_asset_checksum_snapshot_wostma(self) -> str:
        """Serialize AssetChecksum workflow_state_machine registry state as JSON snapshot."""
        mat_wostma_asset__rows = [
            {
                "id": r.asset_checksum_id,
                "stage": r.materials_wostma_stage,
                "checksum_ops": r.checksum_ops_wostma,
                "score": r.compute_asset_checksum_score_wostma(),
            }
            for r in self._mat_wostma_asset__registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "workflow_state_machine", "entity": "AssetChecksum", "rows": mat_wostma_asset__rows}, indent=2)

@dataclass
class MaterialsWorkflowStateMachineSnippetBundleRecord:
    """Finite State Machine Engine record for SnippetBundle in Materials (MAT)."""
    snippet_bundle_id: str
    materials_wostma_stage: str = "SHARED"
    download_rate_wostma: float = 21.3
    mat_wostma_snippe_tags: List[str] = field(default_factory=lambda: ["MAT", "wostma", "snippet_bundle"])
    mat_wostma_snippe_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_snippet_bundle_score_wostma(self, weight: float = 1.39) -> float:
        """Evaluate wostma weighted download_rate score for SnippetBundle."""
        mat_wostma_snippe_raw = (self.download_rate_wostma * weight) + 3.3
        mat_wostma_snippe_clamped = max(18.0, min(153.0, mat_wostma_snippe_raw))
        return round(mat_wostma_snippe_clamped, 4)

    def validate_snippet_bundle_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify SnippetBundle workflow_state_machine invariants and download_rate bounds [18.0, 153.0]."""
        mat_wostma_snippe_issues: List[str] = []
        if not self.snippet_bundle_id:
            mat_wostma_snippe_issues.append("MAT-wostma-03: missing snippet_bundle_id")
        if self.download_rate_wostma < 18.0 or self.download_rate_wostma > 153.0:
            mat_wostma_snippe_issues.append(f"MAT-wostma-03: download_rate={self.download_rate_wostma} outside [18.0, 153.0]")
        if self.materials_wostma_stage not in MAT_WORKFLOW_STATE_MACHINE_STATES:
            mat_wostma_snippe_issues.append(f"MAT-wostma-03: invalid stage {self.materials_wostma_stage}")
        return len(mat_wostma_snippe_issues) == 0, mat_wostma_snippe_issues


class MaterialsWorkflowStateMachineSnippetBundleProcessor:
    """Finite State Machine Engine processor for SnippetBundle within Materials (MAT)."""

    MAT_SNIPPET_BUNDLE_LIMIT = 153
    MAT_SNIPPET_BUNDLE_FACTOR = 1.39

    def __init__(self):
        self._mat_wostma_snippe_registry: Dict[str, MaterialsWorkflowStateMachineSnippetBundleRecord] = {}
        self._mat_wostma_snippe_audit: List[str] = []

    def upsert_snippet_bundle_wostma(self, rec_id: str, value: float, stage: str = "SHARED") -> MaterialsWorkflowStateMachineSnippetBundleRecord:
        """Create or update SnippetBundle record with download_rate in workflow_state_machine."""
        mat_wostma_snippe_rec = MaterialsWorkflowStateMachineSnippetBundleRecord(
            snippet_bundle_id=rec_id,
            materials_wostma_stage=stage,
            download_rate_wostma=float(value),
        )
        self._mat_wostma_snippe_registry[rec_id] = mat_wostma_snippe_rec
        self._mat_wostma_snippe_audit.append(f"MAT:wostma:SnippetBundle:{rec_id}={value:.2f}")
        return mat_wostma_snippe_rec

    def audit_snippet_bundle_drift(self, mat_wostma_snippe_obs: List[float]) -> Dict[str, Any]:
        """Evaluate SnippetBundle threshold drift and integrity digest."""
        mat_wostma_snippe_breaches = [x for x in mat_wostma_snippe_obs if x < 18.0 or x > 153.0]
        mat_wostma_snippe_digest_src = f"MAT:wostma:SnippetBundle:{len(mat_wostma_snippe_obs)}:{len(mat_wostma_snippe_breaches)}"
        mat_wostma_snippe_digest = hashlib.sha256(mat_wostma_snippe_digest_src.encode("utf-8")).hexdigest()[:16]
        mat_wostma_snippe_ratio = round(len(mat_wostma_snippe_breaches) / float(len(mat_wostma_snippe_obs)), 4) if mat_wostma_snippe_obs else 0.0
        return {
            "entity": "SnippetBundle",
            "total": len(mat_wostma_snippe_obs),
            "breaches": len(mat_wostma_snippe_breaches),
            "breach_ratio": mat_wostma_snippe_ratio,
            "digest": mat_wostma_snippe_digest,
        }

    def filter_snippet_bundle_above_wostma(self, min_download_rate: float = 25.0) -> List[MaterialsWorkflowStateMachineSnippetBundleRecord]:
        """Return SnippetBundle records in workflow_state_machine where download_rate_wostma >= threshold."""
        return [r for r in self._mat_wostma_snippe_registry.values() if r.download_rate_wostma >= min_download_rate]

    def export_snippet_bundle_snapshot_wostma(self) -> str:
        """Serialize SnippetBundle workflow_state_machine registry state as JSON snapshot."""
        mat_wostma_snippe_rows = [
            {
                "id": r.snippet_bundle_id,
                "stage": r.materials_wostma_stage,
                "download_rate": r.download_rate_wostma,
                "score": r.compute_snippet_bundle_score_wostma(),
            }
            for r in self._mat_wostma_snippe_registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "workflow_state_machine", "entity": "SnippetBundle", "rows": mat_wostma_snippe_rows}, indent=2)

@dataclass
class MaterialsWorkflowStateMachineSlideDeckRecord:
    """Finite State Machine Engine record for SlideDeck in Materials (MAT)."""
    slide_deck_id: str
    materials_wostma_stage: str = "DEPRECATED"
    version_num_wostma: float = 4.2
    mat_wostma_slide__tags: List[str] = field(default_factory=lambda: ["MAT", "wostma", "slide_deck"])
    mat_wostma_slide__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_slide_deck_score_wostma(self, weight: float = 1.56) -> float:
        """Evaluate wostma weighted version_num score for SlideDeck."""
        mat_wostma_slide__raw = (self.version_num_wostma * weight) + 0.2
        mat_wostma_slide__clamped = max(4.0, min(182.0, mat_wostma_slide__raw))
        return round(mat_wostma_slide__clamped, 4)

    def validate_slide_deck_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify SlideDeck workflow_state_machine invariants and version_num bounds [4.0, 182.0]."""
        mat_wostma_slide__issues: List[str] = []
        if not self.slide_deck_id:
            mat_wostma_slide__issues.append("MAT-wostma-04: missing slide_deck_id")
        if self.version_num_wostma < 4.0 or self.version_num_wostma > 182.0:
            mat_wostma_slide__issues.append(f"MAT-wostma-04: version_num={self.version_num_wostma} outside [4.0, 182.0]")
        if self.materials_wostma_stage not in MAT_WORKFLOW_STATE_MACHINE_STATES:
            mat_wostma_slide__issues.append(f"MAT-wostma-04: invalid stage {self.materials_wostma_stage}")
        return len(mat_wostma_slide__issues) == 0, mat_wostma_slide__issues


class MaterialsWorkflowStateMachineSlideDeckProcessor:
    """Finite State Machine Engine processor for SlideDeck within Materials (MAT)."""

    MAT_SLIDE_DECK_LIMIT = 182
    MAT_SLIDE_DECK_FACTOR = 1.56

    def __init__(self):
        self._mat_wostma_slide__registry: Dict[str, MaterialsWorkflowStateMachineSlideDeckRecord] = {}
        self._mat_wostma_slide__audit: List[str] = []

    def upsert_slide_deck_wostma(self, rec_id: str, value: float, stage: str = "DEPRECATED") -> MaterialsWorkflowStateMachineSlideDeckRecord:
        """Create or update SlideDeck record with version_num in workflow_state_machine."""
        mat_wostma_slide__rec = MaterialsWorkflowStateMachineSlideDeckRecord(
            slide_deck_id=rec_id,
            materials_wostma_stage=stage,
            version_num_wostma=float(value),
        )
        self._mat_wostma_slide__registry[rec_id] = mat_wostma_slide__rec
        self._mat_wostma_slide__audit.append(f"MAT:wostma:SlideDeck:{rec_id}={value:.2f}")
        return mat_wostma_slide__rec

    def entropy_slide_deck_buckets(self, mat_wostma_slide__points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for SlideDeck."""
        if not mat_wostma_slide__points:
            return {"entity": "SlideDeck", "mode": "entropy_wostma", "entropy": 0.0, "bins": bins}
        mat_wostma_slide__lo, mat_wostma_slide__hi = min(mat_wostma_slide__points), max(mat_wostma_slide__points)
        mat_wostma_slide__span = (mat_wostma_slide__hi - mat_wostma_slide__lo) or 1.0
        mat_wostma_slide__hist = [0] * bins
        for mat_wostma_slide__p in mat_wostma_slide__points:
            mat_wostma_slide__bi = min(bins - 1, int(((mat_wostma_slide__p - mat_wostma_slide__lo) / mat_wostma_slide__span) * bins))
            mat_wostma_slide__hist[mat_wostma_slide__bi] += 1
        mat_wostma_slide__tot = float(len(mat_wostma_slide__points))
        mat_wostma_slide__ent = -sum((c / mat_wostma_slide__tot) * math.log2(c / mat_wostma_slide__tot) for c in mat_wostma_slide__hist if c > 0)
        return {
            "entity": "SlideDeck",
            "bins": mat_wostma_slide__hist,
            "entropy": round(mat_wostma_slide__ent, 4),
        }

    def filter_slide_deck_above_wostma(self, min_version_num: float = 14.5) -> List[MaterialsWorkflowStateMachineSlideDeckRecord]:
        """Return SlideDeck records in workflow_state_machine where version_num_wostma >= threshold."""
        return [r for r in self._mat_wostma_slide__registry.values() if r.version_num_wostma >= min_version_num]

    def export_slide_deck_snapshot_wostma(self) -> str:
        """Serialize SlideDeck workflow_state_machine registry state as JSON snapshot."""
        mat_wostma_slide__rows = [
            {
                "id": r.slide_deck_id,
                "stage": r.materials_wostma_stage,
                "version_num": r.version_num_wostma,
                "score": r.compute_slide_deck_score_wostma(),
            }
            for r in self._mat_wostma_slide__registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "workflow_state_machine", "entity": "SlideDeck", "rows": mat_wostma_slide__rows}, indent=2)

@dataclass
class MaterialsWorkflowStateMachineDownloadQuotaRecord:
    """Finite State Machine Engine record for DownloadQuota in Materials (MAT)."""
    download_quota_id: str
    materials_wostma_stage: str = "UPLOADED"
    byte_size_wostma: float = 16.8
    mat_wostma_downlo_tags: List[str] = field(default_factory=lambda: ["MAT", "wostma", "download_quota"])
    mat_wostma_downlo_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_download_quota_score_wostma(self, weight: float = 1.73) -> float:
        """Evaluate wostma weighted byte_size score for DownloadQuota."""
        mat_wostma_downlo_raw = (self.byte_size_wostma * weight) + 1.8
        mat_wostma_downlo_clamped = max(15.0, min(61.0, mat_wostma_downlo_raw))
        return round(mat_wostma_downlo_clamped, 4)

    def validate_download_quota_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify DownloadQuota workflow_state_machine invariants and byte_size bounds [15.0, 61.0]."""
        mat_wostma_downlo_issues: List[str] = []
        if not self.download_quota_id:
            mat_wostma_downlo_issues.append("MAT-wostma-05: missing download_quota_id")
        if self.byte_size_wostma < 15.0 or self.byte_size_wostma > 61.0:
            mat_wostma_downlo_issues.append(f"MAT-wostma-05: byte_size={self.byte_size_wostma} outside [15.0, 61.0]")
        if self.materials_wostma_stage not in MAT_WORKFLOW_STATE_MACHINE_STATES:
            mat_wostma_downlo_issues.append(f"MAT-wostma-05: invalid stage {self.materials_wostma_stage}")
        return len(mat_wostma_downlo_issues) == 0, mat_wostma_downlo_issues


class MaterialsWorkflowStateMachineDownloadQuotaProcessor:
    """Finite State Machine Engine processor for DownloadQuota within Materials (MAT)."""

    MAT_DOWNLOAD_QUOTA_LIMIT = 61
    MAT_DOWNLOAD_QUOTA_FACTOR = 1.73

    def __init__(self):
        self._mat_wostma_downlo_registry: Dict[str, MaterialsWorkflowStateMachineDownloadQuotaRecord] = {}
        self._mat_wostma_downlo_audit: List[str] = []

    def upsert_download_quota_wostma(self, rec_id: str, value: float, stage: str = "UPLOADED") -> MaterialsWorkflowStateMachineDownloadQuotaRecord:
        """Create or update DownloadQuota record with byte_size in workflow_state_machine."""
        mat_wostma_downlo_rec = MaterialsWorkflowStateMachineDownloadQuotaRecord(
            download_quota_id=rec_id,
            materials_wostma_stage=stage,
            byte_size_wostma=float(value),
        )
        self._mat_wostma_downlo_registry[rec_id] = mat_wostma_downlo_rec
        self._mat_wostma_downlo_audit.append(f"MAT:wostma:DownloadQuota:{rec_id}={value:.2f}")
        return mat_wostma_downlo_rec

    def evaluate_download_quota_cohort(self, mat_wostma_downlo_samples: List[float]) -> Dict[str, Any]:
        """Compute DownloadQuota cohort dispersion and z-score outlier count."""
        if not mat_wostma_downlo_samples:
            return {"entity": "DownloadQuota", "mode": "zscore_wostma", "count": 0, "mean": 0.0, "outliers": 0}
        mat_wostma_downlo_scaled = [round((v * self.MAT_DOWNLOAD_QUOTA_FACTOR) + 1.8, 4) for v in mat_wostma_downlo_samples]
        mat_wostma_downlo_n = len(mat_wostma_downlo_scaled)
        mat_wostma_downlo_mean = sum(mat_wostma_downlo_scaled) / float(mat_wostma_downlo_n)
        mat_wostma_downlo_var = sum((x - mat_wostma_downlo_mean) ** 2 for x in mat_wostma_downlo_scaled) / float(mat_wostma_downlo_n)
        mat_wostma_downlo_std = math.sqrt(mat_wostma_downlo_var) or 1e-6
        mat_wostma_downlo_outliers = sum(1 for x in mat_wostma_downlo_scaled if abs(x - mat_wostma_downlo_mean) > 2.0 * mat_wostma_downlo_std)
        return {
            "entity": "DownloadQuota",
            "metric": "byte_size",
            "count": mat_wostma_downlo_n,
            "mean": round(mat_wostma_downlo_mean, 4),
            "std_dev": round(mat_wostma_downlo_std, 4),
            "outliers": mat_wostma_downlo_outliers,
        }

    def filter_download_quota_above_wostma(self, min_byte_size: float = 29.0) -> List[MaterialsWorkflowStateMachineDownloadQuotaRecord]:
        """Return DownloadQuota records in workflow_state_machine where byte_size_wostma >= threshold."""
        return [r for r in self._mat_wostma_downlo_registry.values() if r.byte_size_wostma >= min_byte_size]

    def export_download_quota_snapshot_wostma(self) -> str:
        """Serialize DownloadQuota workflow_state_machine registry state as JSON snapshot."""
        mat_wostma_downlo_rows = [
            {
                "id": r.download_quota_id,
                "stage": r.materials_wostma_stage,
                "byte_size": r.byte_size_wostma,
                "score": r.compute_download_quota_score_wostma(),
            }
            for r in self._mat_wostma_downlo_registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "workflow_state_machine", "entity": "DownloadQuota", "rows": mat_wostma_downlo_rows}, indent=2)

@dataclass
class MaterialsWorkflowStateMachineVersionTagRecord:
    """Finite State Machine Engine record for VersionTag in Materials (MAT)."""
    version_tag_id: str
    materials_wostma_stage: str = "INDEXED"
    checksum_ops_wostma: float = 4.4
    mat_wostma_versio_tags: List[str] = field(default_factory=lambda: ["MAT", "wostma", "version_tag"])
    mat_wostma_versio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_version_tag_score_wostma(self, weight: float = 1.05) -> float:
        """Evaluate wostma weighted checksum_ops score for VersionTag."""
        mat_wostma_versio_raw = (self.checksum_ops_wostma * weight) + 3.4
        mat_wostma_versio_clamped = max(1.0, min(90.0, mat_wostma_versio_raw))
        return round(mat_wostma_versio_clamped, 4)

    def validate_version_tag_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify VersionTag workflow_state_machine invariants and checksum_ops bounds [1.0, 90.0]."""
        mat_wostma_versio_issues: List[str] = []
        if not self.version_tag_id:
            mat_wostma_versio_issues.append("MAT-wostma-06: missing version_tag_id")
        if self.checksum_ops_wostma < 1.0 or self.checksum_ops_wostma > 90.0:
            mat_wostma_versio_issues.append(f"MAT-wostma-06: checksum_ops={self.checksum_ops_wostma} outside [1.0, 90.0]")
        if self.materials_wostma_stage not in MAT_WORKFLOW_STATE_MACHINE_STATES:
            mat_wostma_versio_issues.append(f"MAT-wostma-06: invalid stage {self.materials_wostma_stage}")
        return len(mat_wostma_versio_issues) == 0, mat_wostma_versio_issues


class MaterialsWorkflowStateMachineVersionTagProcessor:
    """Finite State Machine Engine processor for VersionTag within Materials (MAT)."""

    MAT_VERSION_TAG_LIMIT = 90
    MAT_VERSION_TAG_FACTOR = 1.05

    def __init__(self):
        self._mat_wostma_versio_registry: Dict[str, MaterialsWorkflowStateMachineVersionTagRecord] = {}
        self._mat_wostma_versio_audit: List[str] = []

    def upsert_version_tag_wostma(self, rec_id: str, value: float, stage: str = "INDEXED") -> MaterialsWorkflowStateMachineVersionTagRecord:
        """Create or update VersionTag record with checksum_ops in workflow_state_machine."""
        mat_wostma_versio_rec = MaterialsWorkflowStateMachineVersionTagRecord(
            version_tag_id=rec_id,
            materials_wostma_stage=stage,
            checksum_ops_wostma=float(value),
        )
        self._mat_wostma_versio_registry[rec_id] = mat_wostma_versio_rec
        self._mat_wostma_versio_audit.append(f"MAT:wostma:VersionTag:{rec_id}={value:.2f}")
        return mat_wostma_versio_rec

    def smooth_version_tag_series(self, mat_wostma_versio_series: List[float], alpha: float = 0.65) -> Dict[str, Any]:
        """Apply exponential smoothing over VersionTag checksum_ops time series."""
        if not mat_wostma_versio_series:
            return {"entity": "VersionTag", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        mat_wostma_versio_ema = mat_wostma_versio_series[0] * self.MAT_VERSION_TAG_FACTOR
        mat_wostma_versio_prev = mat_wostma_versio_ema
        for mat_wostma_versio_pt in mat_wostma_versio_series[1:]:
            mat_wostma_versio_prev = mat_wostma_versio_ema
            mat_wostma_versio_adj = (mat_wostma_versio_pt * self.MAT_VERSION_TAG_FACTOR) + 3.4
            mat_wostma_versio_ema = (alpha * mat_wostma_versio_adj) + ((1.0 - alpha) * mat_wostma_versio_ema)
        return {
            "entity": "VersionTag",
            "metric": "checksum_ops",
            "ema": round(mat_wostma_versio_ema, 4),
            "slope": round(mat_wostma_versio_ema - mat_wostma_versio_prev, 4),
        }

    def filter_version_tag_above_wostma(self, min_checksum_ops: float = 18.5) -> List[MaterialsWorkflowStateMachineVersionTagRecord]:
        """Return VersionTag records in workflow_state_machine where checksum_ops_wostma >= threshold."""
        return [r for r in self._mat_wostma_versio_registry.values() if r.checksum_ops_wostma >= min_checksum_ops]

    def export_version_tag_snapshot_wostma(self) -> str:
        """Serialize VersionTag workflow_state_machine registry state as JSON snapshot."""
        mat_wostma_versio_rows = [
            {
                "id": r.version_tag_id,
                "stage": r.materials_wostma_stage,
                "checksum_ops": r.checksum_ops_wostma,
                "score": r.compute_version_tag_score_wostma(),
            }
            for r in self._mat_wostma_versio_registry.values()
        ]
        return json.dumps({"domain": "materials", "module": "workflow_state_machine", "entity": "VersionTag", "rows": mat_wostma_versio_rows}, indent=2)
