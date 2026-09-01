"""Enterprise LMS Question Bank: Finite State Machine Engine.

Domain Code: QBK | Module: question_bank.workflow_state_machine
Implements deterministic state transitions, guard predicates, and history for ItemStem, QtiEnvelope, and AikenBlock.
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

QBK_WORKFLOW_STATE_MACHINE_VERSION = "2.6.3"
QBK_WORKFLOW_STATE_MACHINE_SEED = 383
QBK_WORKFLOW_STATE_MACHINE_STATES = ('AUTHORED', 'CALIBRATED', 'ACTIVE', 'RETIRED')
QBK_WORKFLOW_STATE_MACHINE_METRICS = ('p_value', 'discrimination', 'guess_param', 'exposure_cnt')


@dataclass
class QuestionBankWorkflowStateMachineDescriptor:
    """Typed descriptor for Question Bank ItemStem (QBK)."""
    question_bank_uid: str = field(default_factory=lambda: f"QBK-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ItemStem"
    lifecycle_state: str = "AUTHORED"
    p_value: float = 0.58
    discrimination: float = 2.15
    guess_param: float = 33.0
    exposure_cnt: float = 1.4
    labels: List[str] = field(default_factory=lambda: ["question_bank", "qbk", "workflow_state_machine"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_qbk(self) -> str:
        """Generate deterministic SHA-256 signature for ItemStem."""
        raw_str = f"{self.question_bank_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.p_value:.4f}|qbk_workflow_state_machine_383"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_qbk_map(self) -> Dict[str, Any]:
        """Convert ItemStem descriptor to canonical dictionary."""
        return {
            "question_bank_uid": self.question_bank_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "p_value": self.p_value,
            "discrimination": self.discrimination,
            "guess_param": self.guess_param,
            "exposure_cnt": self.exposure_cnt,
            "signature": self.signature_qbk(),
        }

class QuestionBankWorkflowStateMachineMachine:
    """Deterministic finite state machine for Question Bank (QBK)."""

    TRANSITIONS_QBK: Dict[str, Set[str]] = {
        "AUTHORED": {"CALIBRATED", "RETIRED"},
        "CALIBRATED": {"ACTIVE", "RETIRED"},
        "ACTIVE": {"RETIRED", "CALIBRATED"},
        "RETIRED": set(),
    }

    def __init__(self):
        self._question_bank_states: Dict[str, str] = {}
        self._question_bank_history: Dict[str, List[Tuple[str, str, str]]] = defaultdict(list)
        self._guards: Dict[Tuple[str, str], Callable[[Dict[str, Any]], bool]] = {}

    def register_item_stem_guard(self, src: str, dst: str, fn: Callable[[Dict[str, Any]], bool]) -> None:
        self._guards[(src, dst)] = fn

    def transition_qti_envelope(self, entity_id: str, target_state: str, context: Optional[Dict[str, Any]] = None) -> Tuple[bool, str]:
        """Attempt guarded transition for QtiEnvelope to target_state."""
        current = self._question_bank_states.get(entity_id, "AUTHORED")
        allowed = self.TRANSITIONS_QBK.get(current, set())
        if target_state not in allowed:
            return False, f"Disallowed question_bank transition {current} -> {target_state}"
        guard = self._guards.get((current, target_state))
        if guard and not guard(context or {}):
            return False, f"Guard blocked question_bank transition {current} -> {target_state}"
        self._question_bank_states[entity_id] = target_state
        self._question_bank_history[entity_id].append((current, target_state, datetime.now(timezone.utc).isoformat()))
        return True, target_state

@dataclass
class QuestionBankWorkflowStateMachineItemStemRecord:
    """Finite State Machine Engine record for ItemStem in Question Bank (QBK)."""
    item_stem_id: str
    question_bank_wostma_stage: str = "AUTHORED"
    p_value_wostma: float = 11.1
    qbk_wostma_item_s_tags: List[str] = field(default_factory=lambda: ["QBK", "wostma", "item_stem"])
    qbk_wostma_item_s_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_item_stem_score_wostma(self, weight: float = 1.43) -> float:
        """Evaluate wostma weighted p_value score for ItemStem."""
        qbk_wostma_item_s_raw = (self.p_value_wostma * weight) + 2.1
        qbk_wostma_item_s_clamped = max(9.0, min(133.0, qbk_wostma_item_s_raw))
        return round(qbk_wostma_item_s_clamped, 4)

    def validate_item_stem_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify ItemStem workflow_state_machine invariants and p_value bounds [9.0, 133.0]."""
        qbk_wostma_item_s_issues: List[str] = []
        if not self.item_stem_id:
            qbk_wostma_item_s_issues.append("QBK-wostma-01: missing item_stem_id")
        if self.p_value_wostma < 9.0 or self.p_value_wostma > 133.0:
            qbk_wostma_item_s_issues.append(f"QBK-wostma-01: p_value={self.p_value_wostma} outside [9.0, 133.0]")
        if self.question_bank_wostma_stage not in QBK_WORKFLOW_STATE_MACHINE_STATES:
            qbk_wostma_item_s_issues.append(f"QBK-wostma-01: invalid stage {self.question_bank_wostma_stage}")
        return len(qbk_wostma_item_s_issues) == 0, qbk_wostma_item_s_issues


class QuestionBankWorkflowStateMachineItemStemProcessor:
    """Finite State Machine Engine processor for ItemStem within Question Bank (QBK)."""

    QBK_ITEM_STEM_LIMIT = 133
    QBK_ITEM_STEM_FACTOR = 1.43

    def __init__(self):
        self._qbk_wostma_item_s_registry: Dict[str, QuestionBankWorkflowStateMachineItemStemRecord] = {}
        self._qbk_wostma_item_s_audit: List[str] = []

    def upsert_item_stem_wostma(self, rec_id: str, value: float, stage: str = "AUTHORED") -> QuestionBankWorkflowStateMachineItemStemRecord:
        """Create or update ItemStem record with p_value in workflow_state_machine."""
        qbk_wostma_item_s_rec = QuestionBankWorkflowStateMachineItemStemRecord(
            item_stem_id=rec_id,
            question_bank_wostma_stage=stage,
            p_value_wostma=float(value),
        )
        self._qbk_wostma_item_s_registry[rec_id] = qbk_wostma_item_s_rec
        self._qbk_wostma_item_s_audit.append(f"QBK:wostma:ItemStem:{rec_id}={value:.2f}")
        return qbk_wostma_item_s_rec

    def smooth_item_stem_series(self, qbk_wostma_item_s_series: List[float], alpha: float = 0.38) -> Dict[str, Any]:
        """Apply exponential smoothing over ItemStem p_value time series."""
        if not qbk_wostma_item_s_series:
            return {"entity": "ItemStem", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        qbk_wostma_item_s_ema = qbk_wostma_item_s_series[0] * self.QBK_ITEM_STEM_FACTOR
        qbk_wostma_item_s_prev = qbk_wostma_item_s_ema
        for qbk_wostma_item_s_pt in qbk_wostma_item_s_series[1:]:
            qbk_wostma_item_s_prev = qbk_wostma_item_s_ema
            qbk_wostma_item_s_adj = (qbk_wostma_item_s_pt * self.QBK_ITEM_STEM_FACTOR) + 2.1
            qbk_wostma_item_s_ema = (alpha * qbk_wostma_item_s_adj) + ((1.0 - alpha) * qbk_wostma_item_s_ema)
        return {
            "entity": "ItemStem",
            "metric": "p_value",
            "ema": round(qbk_wostma_item_s_ema, 4),
            "slope": round(qbk_wostma_item_s_ema - qbk_wostma_item_s_prev, 4),
        }

    def filter_item_stem_above_wostma(self, min_p_value: float = 9.0) -> List[QuestionBankWorkflowStateMachineItemStemRecord]:
        """Return ItemStem records in workflow_state_machine where p_value_wostma >= threshold."""
        return [r for r in self._qbk_wostma_item_s_registry.values() if r.p_value_wostma >= min_p_value]

    def export_item_stem_snapshot_wostma(self) -> str:
        """Serialize ItemStem workflow_state_machine registry state as JSON snapshot."""
        qbk_wostma_item_s_rows = [
            {
                "id": r.item_stem_id,
                "stage": r.question_bank_wostma_stage,
                "p_value": r.p_value_wostma,
                "score": r.compute_item_stem_score_wostma(),
            }
            for r in self._qbk_wostma_item_s_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "workflow_state_machine", "entity": "ItemStem", "rows": qbk_wostma_item_s_rows}, indent=2)

@dataclass
class QuestionBankWorkflowStateMachineQtiEnvelopeRecord:
    """Finite State Machine Engine record for QtiEnvelope in Question Bank (QBK)."""
    qti_envelope_id: str
    question_bank_wostma_stage: str = "CALIBRATED"
    discrimination_wostma: float = 22.8
    qbk_wostma_qti_en_tags: List[str] = field(default_factory=lambda: ["QBK", "wostma", "qti_envelope"])
    qbk_wostma_qti_en_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_qti_envelope_score_wostma(self, weight: float = 1.6) -> float:
        """Evaluate wostma weighted discrimination score for QtiEnvelope."""
        qbk_wostma_qti_en_raw = (self.discrimination_wostma * weight) + 2.8
        qbk_wostma_qti_en_clamped = max(20.0, min(162.0, qbk_wostma_qti_en_raw))
        return round(qbk_wostma_qti_en_clamped, 4)

    def validate_qti_envelope_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify QtiEnvelope workflow_state_machine invariants and discrimination bounds [20.0, 162.0]."""
        qbk_wostma_qti_en_issues: List[str] = []
        if not self.qti_envelope_id:
            qbk_wostma_qti_en_issues.append("QBK-wostma-02: missing qti_envelope_id")
        if self.discrimination_wostma < 20.0 or self.discrimination_wostma > 162.0:
            qbk_wostma_qti_en_issues.append(f"QBK-wostma-02: discrimination={self.discrimination_wostma} outside [20.0, 162.0]")
        if self.question_bank_wostma_stage not in QBK_WORKFLOW_STATE_MACHINE_STATES:
            qbk_wostma_qti_en_issues.append(f"QBK-wostma-02: invalid stage {self.question_bank_wostma_stage}")
        return len(qbk_wostma_qti_en_issues) == 0, qbk_wostma_qti_en_issues


class QuestionBankWorkflowStateMachineQtiEnvelopeProcessor:
    """Finite State Machine Engine processor for QtiEnvelope within Question Bank (QBK)."""

    QBK_QTI_ENVELOPE_LIMIT = 162
    QBK_QTI_ENVELOPE_FACTOR = 1.6

    def __init__(self):
        self._qbk_wostma_qti_en_registry: Dict[str, QuestionBankWorkflowStateMachineQtiEnvelopeRecord] = {}
        self._qbk_wostma_qti_en_audit: List[str] = []

    def upsert_qti_envelope_wostma(self, rec_id: str, value: float, stage: str = "CALIBRATED") -> QuestionBankWorkflowStateMachineQtiEnvelopeRecord:
        """Create or update QtiEnvelope record with discrimination in workflow_state_machine."""
        qbk_wostma_qti_en_rec = QuestionBankWorkflowStateMachineQtiEnvelopeRecord(
            qti_envelope_id=rec_id,
            question_bank_wostma_stage=stage,
            discrimination_wostma=float(value),
        )
        self._qbk_wostma_qti_en_registry[rec_id] = qbk_wostma_qti_en_rec
        self._qbk_wostma_qti_en_audit.append(f"QBK:wostma:QtiEnvelope:{rec_id}={value:.2f}")
        return qbk_wostma_qti_en_rec

    def quantiles_qti_envelope_band(self, qbk_wostma_qti_en_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for QtiEnvelope discrimination."""
        if not qbk_wostma_qti_en_values:
            return {"entity": "QtiEnvelope", "mode": "quantile_wostma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        qbk_wostma_qti_en_sorted = sorted(round(v * self.QBK_QTI_ENVELOPE_FACTOR + 2.8, 4) for v in qbk_wostma_qti_en_values)
        qbk_wostma_qti_en_k = len(qbk_wostma_qti_en_sorted) - 1
        qbk_wostma_qti_en_p25 = qbk_wostma_qti_en_sorted[int(0.25 * qbk_wostma_qti_en_k)]
        qbk_wostma_qti_en_p50 = qbk_wostma_qti_en_sorted[int(0.50 * qbk_wostma_qti_en_k)]
        qbk_wostma_qti_en_p90 = qbk_wostma_qti_en_sorted[int(0.90 * qbk_wostma_qti_en_k)]
        return {
            "entity": "QtiEnvelope",
            "metric": "discrimination",
            "p25": qbk_wostma_qti_en_p25,
            "p50": qbk_wostma_qti_en_p50,
            "p90": qbk_wostma_qti_en_p90,
        }

    def filter_qti_envelope_above_wostma(self, min_discrimination: float = 23.5) -> List[QuestionBankWorkflowStateMachineQtiEnvelopeRecord]:
        """Return QtiEnvelope records in workflow_state_machine where discrimination_wostma >= threshold."""
        return [r for r in self._qbk_wostma_qti_en_registry.values() if r.discrimination_wostma >= min_discrimination]

    def export_qti_envelope_snapshot_wostma(self) -> str:
        """Serialize QtiEnvelope workflow_state_machine registry state as JSON snapshot."""
        qbk_wostma_qti_en_rows = [
            {
                "id": r.qti_envelope_id,
                "stage": r.question_bank_wostma_stage,
                "discrimination": r.discrimination_wostma,
                "score": r.compute_qti_envelope_score_wostma(),
            }
            for r in self._qbk_wostma_qti_en_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "workflow_state_machine", "entity": "QtiEnvelope", "rows": qbk_wostma_qti_en_rows}, indent=2)

@dataclass
class QuestionBankWorkflowStateMachineAikenBlockRecord:
    """Finite State Machine Engine record for AikenBlock in Question Bank (QBK)."""
    aiken_block_id: str
    question_bank_wostma_stage: str = "ACTIVE"
    guess_param_wostma: float = 9.5
    qbk_wostma_aiken__tags: List[str] = field(default_factory=lambda: ["QBK", "wostma", "aiken_block"])
    qbk_wostma_aiken__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_aiken_block_score_wostma(self, weight: float = 1.77) -> float:
        """Evaluate wostma weighted guess_param score for AikenBlock."""
        qbk_wostma_aiken__raw = (self.guess_param_wostma * weight) + 3.5
        qbk_wostma_aiken__clamped = max(6.0, min(191.0, qbk_wostma_aiken__raw))
        return round(qbk_wostma_aiken__clamped, 4)

    def validate_aiken_block_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify AikenBlock workflow_state_machine invariants and guess_param bounds [6.0, 191.0]."""
        qbk_wostma_aiken__issues: List[str] = []
        if not self.aiken_block_id:
            qbk_wostma_aiken__issues.append("QBK-wostma-03: missing aiken_block_id")
        if self.guess_param_wostma < 6.0 or self.guess_param_wostma > 191.0:
            qbk_wostma_aiken__issues.append(f"QBK-wostma-03: guess_param={self.guess_param_wostma} outside [6.0, 191.0]")
        if self.question_bank_wostma_stage not in QBK_WORKFLOW_STATE_MACHINE_STATES:
            qbk_wostma_aiken__issues.append(f"QBK-wostma-03: invalid stage {self.question_bank_wostma_stage}")
        return len(qbk_wostma_aiken__issues) == 0, qbk_wostma_aiken__issues


class QuestionBankWorkflowStateMachineAikenBlockProcessor:
    """Finite State Machine Engine processor for AikenBlock within Question Bank (QBK)."""

    QBK_AIKEN_BLOCK_LIMIT = 191
    QBK_AIKEN_BLOCK_FACTOR = 1.77

    def __init__(self):
        self._qbk_wostma_aiken__registry: Dict[str, QuestionBankWorkflowStateMachineAikenBlockRecord] = {}
        self._qbk_wostma_aiken__audit: List[str] = []

    def upsert_aiken_block_wostma(self, rec_id: str, value: float, stage: str = "ACTIVE") -> QuestionBankWorkflowStateMachineAikenBlockRecord:
        """Create or update AikenBlock record with guess_param in workflow_state_machine."""
        qbk_wostma_aiken__rec = QuestionBankWorkflowStateMachineAikenBlockRecord(
            aiken_block_id=rec_id,
            question_bank_wostma_stage=stage,
            guess_param_wostma=float(value),
        )
        self._qbk_wostma_aiken__registry[rec_id] = qbk_wostma_aiken__rec
        self._qbk_wostma_aiken__audit.append(f"QBK:wostma:AikenBlock:{rec_id}={value:.2f}")
        return qbk_wostma_aiken__rec

    def audit_aiken_block_drift(self, qbk_wostma_aiken__obs: List[float]) -> Dict[str, Any]:
        """Evaluate AikenBlock threshold drift and integrity digest."""
        qbk_wostma_aiken__breaches = [x for x in qbk_wostma_aiken__obs if x < 6.0 or x > 191.0]
        qbk_wostma_aiken__digest_src = f"QBK:wostma:AikenBlock:{len(qbk_wostma_aiken__obs)}:{len(qbk_wostma_aiken__breaches)}"
        qbk_wostma_aiken__digest = hashlib.sha256(qbk_wostma_aiken__digest_src.encode("utf-8")).hexdigest()[:16]
        qbk_wostma_aiken__ratio = round(len(qbk_wostma_aiken__breaches) / float(len(qbk_wostma_aiken__obs)), 4) if qbk_wostma_aiken__obs else 0.0
        return {
            "entity": "AikenBlock",
            "total": len(qbk_wostma_aiken__obs),
            "breaches": len(qbk_wostma_aiken__breaches),
            "breach_ratio": qbk_wostma_aiken__ratio,
            "digest": qbk_wostma_aiken__digest,
        }

    def filter_aiken_block_above_wostma(self, min_guess_param: float = 13.0) -> List[QuestionBankWorkflowStateMachineAikenBlockRecord]:
        """Return AikenBlock records in workflow_state_machine where guess_param_wostma >= threshold."""
        return [r for r in self._qbk_wostma_aiken__registry.values() if r.guess_param_wostma >= min_guess_param]

    def export_aiken_block_snapshot_wostma(self) -> str:
        """Serialize AikenBlock workflow_state_machine registry state as JSON snapshot."""
        qbk_wostma_aiken__rows = [
            {
                "id": r.aiken_block_id,
                "stage": r.question_bank_wostma_stage,
                "guess_param": r.guess_param_wostma,
                "score": r.compute_aiken_block_score_wostma(),
            }
            for r in self._qbk_wostma_aiken__registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "workflow_state_machine", "entity": "AikenBlock", "rows": qbk_wostma_aiken__rows}, indent=2)

@dataclass
class QuestionBankWorkflowStateMachineBloomTagRecord:
    """Finite State Machine Engine record for BloomTag in Question Bank (QBK)."""
    bloom_tag_id: str
    question_bank_wostma_stage: str = "RETIRED"
    exposure_cnt_wostma: float = 21.2
    qbk_wostma_bloom__tags: List[str] = field(default_factory=lambda: ["QBK", "wostma", "bloom_tag"])
    qbk_wostma_bloom__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_bloom_tag_score_wostma(self, weight: float = 1.09) -> float:
        """Evaluate wostma weighted exposure_cnt score for BloomTag."""
        qbk_wostma_bloom__raw = (self.exposure_cnt_wostma * weight) + 4.2
        qbk_wostma_bloom__clamped = max(17.0, min(70.0, qbk_wostma_bloom__raw))
        return round(qbk_wostma_bloom__clamped, 4)

    def validate_bloom_tag_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify BloomTag workflow_state_machine invariants and exposure_cnt bounds [17.0, 70.0]."""
        qbk_wostma_bloom__issues: List[str] = []
        if not self.bloom_tag_id:
            qbk_wostma_bloom__issues.append("QBK-wostma-04: missing bloom_tag_id")
        if self.exposure_cnt_wostma < 17.0 or self.exposure_cnt_wostma > 70.0:
            qbk_wostma_bloom__issues.append(f"QBK-wostma-04: exposure_cnt={self.exposure_cnt_wostma} outside [17.0, 70.0]")
        if self.question_bank_wostma_stage not in QBK_WORKFLOW_STATE_MACHINE_STATES:
            qbk_wostma_bloom__issues.append(f"QBK-wostma-04: invalid stage {self.question_bank_wostma_stage}")
        return len(qbk_wostma_bloom__issues) == 0, qbk_wostma_bloom__issues


class QuestionBankWorkflowStateMachineBloomTagProcessor:
    """Finite State Machine Engine processor for BloomTag within Question Bank (QBK)."""

    QBK_BLOOM_TAG_LIMIT = 70
    QBK_BLOOM_TAG_FACTOR = 1.09

    def __init__(self):
        self._qbk_wostma_bloom__registry: Dict[str, QuestionBankWorkflowStateMachineBloomTagRecord] = {}
        self._qbk_wostma_bloom__audit: List[str] = []

    def upsert_bloom_tag_wostma(self, rec_id: str, value: float, stage: str = "RETIRED") -> QuestionBankWorkflowStateMachineBloomTagRecord:
        """Create or update BloomTag record with exposure_cnt in workflow_state_machine."""
        qbk_wostma_bloom__rec = QuestionBankWorkflowStateMachineBloomTagRecord(
            bloom_tag_id=rec_id,
            question_bank_wostma_stage=stage,
            exposure_cnt_wostma=float(value),
        )
        self._qbk_wostma_bloom__registry[rec_id] = qbk_wostma_bloom__rec
        self._qbk_wostma_bloom__audit.append(f"QBK:wostma:BloomTag:{rec_id}={value:.2f}")
        return qbk_wostma_bloom__rec

    def entropy_bloom_tag_buckets(self, qbk_wostma_bloom__points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for BloomTag."""
        if not qbk_wostma_bloom__points:
            return {"entity": "BloomTag", "mode": "entropy_wostma", "entropy": 0.0, "bins": bins}
        qbk_wostma_bloom__lo, qbk_wostma_bloom__hi = min(qbk_wostma_bloom__points), max(qbk_wostma_bloom__points)
        qbk_wostma_bloom__span = (qbk_wostma_bloom__hi - qbk_wostma_bloom__lo) or 1.0
        qbk_wostma_bloom__hist = [0] * bins
        for qbk_wostma_bloom__p in qbk_wostma_bloom__points:
            qbk_wostma_bloom__bi = min(bins - 1, int(((qbk_wostma_bloom__p - qbk_wostma_bloom__lo) / qbk_wostma_bloom__span) * bins))
            qbk_wostma_bloom__hist[qbk_wostma_bloom__bi] += 1
        qbk_wostma_bloom__tot = float(len(qbk_wostma_bloom__points))
        qbk_wostma_bloom__ent = -sum((c / qbk_wostma_bloom__tot) * math.log2(c / qbk_wostma_bloom__tot) for c in qbk_wostma_bloom__hist if c > 0)
        return {
            "entity": "BloomTag",
            "bins": qbk_wostma_bloom__hist,
            "entropy": round(qbk_wostma_bloom__ent, 4),
        }

    def filter_bloom_tag_above_wostma(self, min_exposure_cnt: float = 27.5) -> List[QuestionBankWorkflowStateMachineBloomTagRecord]:
        """Return BloomTag records in workflow_state_machine where exposure_cnt_wostma >= threshold."""
        return [r for r in self._qbk_wostma_bloom__registry.values() if r.exposure_cnt_wostma >= min_exposure_cnt]

    def export_bloom_tag_snapshot_wostma(self) -> str:
        """Serialize BloomTag workflow_state_machine registry state as JSON snapshot."""
        qbk_wostma_bloom__rows = [
            {
                "id": r.bloom_tag_id,
                "stage": r.question_bank_wostma_stage,
                "exposure_cnt": r.exposure_cnt_wostma,
                "score": r.compute_bloom_tag_score_wostma(),
            }
            for r in self._qbk_wostma_bloom__registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "workflow_state_machine", "entity": "BloomTag", "rows": qbk_wostma_bloom__rows}, indent=2)

@dataclass
class QuestionBankWorkflowStateMachineDistractorStatRecord:
    """Finite State Machine Engine record for DistractorStat in Question Bank (QBK)."""
    distractor_stat_id: str
    question_bank_wostma_stage: str = "AUTHORED"
    p_value_wostma: float = 3.2
    qbk_wostma_distra_tags: List[str] = field(default_factory=lambda: ["QBK", "wostma", "distractor_stat"])
    qbk_wostma_distra_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_distractor_stat_score_wostma(self, weight: float = 1.26) -> float:
        """Evaluate wostma weighted p_value score for DistractorStat."""
        qbk_wostma_distra_raw = (self.p_value_wostma * weight) + 0.2
        qbk_wostma_distra_clamped = max(3.0, min(99.0, qbk_wostma_distra_raw))
        return round(qbk_wostma_distra_clamped, 4)

    def validate_distractor_stat_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify DistractorStat workflow_state_machine invariants and p_value bounds [3.0, 99.0]."""
        qbk_wostma_distra_issues: List[str] = []
        if not self.distractor_stat_id:
            qbk_wostma_distra_issues.append("QBK-wostma-05: missing distractor_stat_id")
        if self.p_value_wostma < 3.0 or self.p_value_wostma > 99.0:
            qbk_wostma_distra_issues.append(f"QBK-wostma-05: p_value={self.p_value_wostma} outside [3.0, 99.0]")
        if self.question_bank_wostma_stage not in QBK_WORKFLOW_STATE_MACHINE_STATES:
            qbk_wostma_distra_issues.append(f"QBK-wostma-05: invalid stage {self.question_bank_wostma_stage}")
        return len(qbk_wostma_distra_issues) == 0, qbk_wostma_distra_issues


class QuestionBankWorkflowStateMachineDistractorStatProcessor:
    """Finite State Machine Engine processor for DistractorStat within Question Bank (QBK)."""

    QBK_DISTRACTOR_STAT_LIMIT = 99
    QBK_DISTRACTOR_STAT_FACTOR = 1.26

    def __init__(self):
        self._qbk_wostma_distra_registry: Dict[str, QuestionBankWorkflowStateMachineDistractorStatRecord] = {}
        self._qbk_wostma_distra_audit: List[str] = []

    def upsert_distractor_stat_wostma(self, rec_id: str, value: float, stage: str = "AUTHORED") -> QuestionBankWorkflowStateMachineDistractorStatRecord:
        """Create or update DistractorStat record with p_value in workflow_state_machine."""
        qbk_wostma_distra_rec = QuestionBankWorkflowStateMachineDistractorStatRecord(
            distractor_stat_id=rec_id,
            question_bank_wostma_stage=stage,
            p_value_wostma=float(value),
        )
        self._qbk_wostma_distra_registry[rec_id] = qbk_wostma_distra_rec
        self._qbk_wostma_distra_audit.append(f"QBK:wostma:DistractorStat:{rec_id}={value:.2f}")
        return qbk_wostma_distra_rec

    def evaluate_distractor_stat_cohort(self, qbk_wostma_distra_samples: List[float]) -> Dict[str, Any]:
        """Compute DistractorStat cohort dispersion and z-score outlier count."""
        if not qbk_wostma_distra_samples:
            return {"entity": "DistractorStat", "mode": "zscore_wostma", "count": 0, "mean": 0.0, "outliers": 0}
        qbk_wostma_distra_scaled = [round((v * self.QBK_DISTRACTOR_STAT_FACTOR) + 0.2, 4) for v in qbk_wostma_distra_samples]
        qbk_wostma_distra_n = len(qbk_wostma_distra_scaled)
        qbk_wostma_distra_mean = sum(qbk_wostma_distra_scaled) / float(qbk_wostma_distra_n)
        qbk_wostma_distra_var = sum((x - qbk_wostma_distra_mean) ** 2 for x in qbk_wostma_distra_scaled) / float(qbk_wostma_distra_n)
        qbk_wostma_distra_std = math.sqrt(qbk_wostma_distra_var) or 1e-6
        qbk_wostma_distra_outliers = sum(1 for x in qbk_wostma_distra_scaled if abs(x - qbk_wostma_distra_mean) > 2.0 * qbk_wostma_distra_std)
        return {
            "entity": "DistractorStat",
            "metric": "p_value",
            "count": qbk_wostma_distra_n,
            "mean": round(qbk_wostma_distra_mean, 4),
            "std_dev": round(qbk_wostma_distra_std, 4),
            "outliers": qbk_wostma_distra_outliers,
        }

    def filter_distractor_stat_above_wostma(self, min_p_value: float = 17.0) -> List[QuestionBankWorkflowStateMachineDistractorStatRecord]:
        """Return DistractorStat records in workflow_state_machine where p_value_wostma >= threshold."""
        return [r for r in self._qbk_wostma_distra_registry.values() if r.p_value_wostma >= min_p_value]

    def export_distractor_stat_snapshot_wostma(self) -> str:
        """Serialize DistractorStat workflow_state_machine registry state as JSON snapshot."""
        qbk_wostma_distra_rows = [
            {
                "id": r.distractor_stat_id,
                "stage": r.question_bank_wostma_stage,
                "p_value": r.p_value_wostma,
                "score": r.compute_distractor_stat_score_wostma(),
            }
            for r in self._qbk_wostma_distra_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "workflow_state_machine", "entity": "DistractorStat", "rows": qbk_wostma_distra_rows}, indent=2)

@dataclass
class QuestionBankWorkflowStateMachineDifficultyParamRecord:
    """Finite State Machine Engine record for DifficultyParam in Question Bank (QBK)."""
    difficulty_param_id: str
    question_bank_wostma_stage: str = "CALIBRATED"
    discrimination_wostma: float = 14.9
    qbk_wostma_diffic_tags: List[str] = field(default_factory=lambda: ["QBK", "wostma", "difficulty_param"])
    qbk_wostma_diffic_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_difficulty_param_score_wostma(self, weight: float = 1.43) -> float:
        """Evaluate wostma weighted discrimination score for DifficultyParam."""
        qbk_wostma_diffic_raw = (self.discrimination_wostma * weight) + 0.9
        qbk_wostma_diffic_clamped = max(14.0, min(128.0, qbk_wostma_diffic_raw))
        return round(qbk_wostma_diffic_clamped, 4)

    def validate_difficulty_param_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify DifficultyParam workflow_state_machine invariants and discrimination bounds [14.0, 128.0]."""
        qbk_wostma_diffic_issues: List[str] = []
        if not self.difficulty_param_id:
            qbk_wostma_diffic_issues.append("QBK-wostma-06: missing difficulty_param_id")
        if self.discrimination_wostma < 14.0 or self.discrimination_wostma > 128.0:
            qbk_wostma_diffic_issues.append(f"QBK-wostma-06: discrimination={self.discrimination_wostma} outside [14.0, 128.0]")
        if self.question_bank_wostma_stage not in QBK_WORKFLOW_STATE_MACHINE_STATES:
            qbk_wostma_diffic_issues.append(f"QBK-wostma-06: invalid stage {self.question_bank_wostma_stage}")
        return len(qbk_wostma_diffic_issues) == 0, qbk_wostma_diffic_issues


class QuestionBankWorkflowStateMachineDifficultyParamProcessor:
    """Finite State Machine Engine processor for DifficultyParam within Question Bank (QBK)."""

    QBK_DIFFICULTY_PARAM_LIMIT = 128
    QBK_DIFFICULTY_PARAM_FACTOR = 1.43

    def __init__(self):
        self._qbk_wostma_diffic_registry: Dict[str, QuestionBankWorkflowStateMachineDifficultyParamRecord] = {}
        self._qbk_wostma_diffic_audit: List[str] = []

    def upsert_difficulty_param_wostma(self, rec_id: str, value: float, stage: str = "CALIBRATED") -> QuestionBankWorkflowStateMachineDifficultyParamRecord:
        """Create or update DifficultyParam record with discrimination in workflow_state_machine."""
        qbk_wostma_diffic_rec = QuestionBankWorkflowStateMachineDifficultyParamRecord(
            difficulty_param_id=rec_id,
            question_bank_wostma_stage=stage,
            discrimination_wostma=float(value),
        )
        self._qbk_wostma_diffic_registry[rec_id] = qbk_wostma_diffic_rec
        self._qbk_wostma_diffic_audit.append(f"QBK:wostma:DifficultyParam:{rec_id}={value:.2f}")
        return qbk_wostma_diffic_rec

    def smooth_difficulty_param_series(self, qbk_wostma_diffic_series: List[float], alpha: float = 0.43) -> Dict[str, Any]:
        """Apply exponential smoothing over DifficultyParam discrimination time series."""
        if not qbk_wostma_diffic_series:
            return {"entity": "DifficultyParam", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        qbk_wostma_diffic_ema = qbk_wostma_diffic_series[0] * self.QBK_DIFFICULTY_PARAM_FACTOR
        qbk_wostma_diffic_prev = qbk_wostma_diffic_ema
        for qbk_wostma_diffic_pt in qbk_wostma_diffic_series[1:]:
            qbk_wostma_diffic_prev = qbk_wostma_diffic_ema
            qbk_wostma_diffic_adj = (qbk_wostma_diffic_pt * self.QBK_DIFFICULTY_PARAM_FACTOR) + 0.9
            qbk_wostma_diffic_ema = (alpha * qbk_wostma_diffic_adj) + ((1.0 - alpha) * qbk_wostma_diffic_ema)
        return {
            "entity": "DifficultyParam",
            "metric": "discrimination",
            "ema": round(qbk_wostma_diffic_ema, 4),
            "slope": round(qbk_wostma_diffic_ema - qbk_wostma_diffic_prev, 4),
        }

    def filter_difficulty_param_above_wostma(self, min_discrimination: float = 31.5) -> List[QuestionBankWorkflowStateMachineDifficultyParamRecord]:
        """Return DifficultyParam records in workflow_state_machine where discrimination_wostma >= threshold."""
        return [r for r in self._qbk_wostma_diffic_registry.values() if r.discrimination_wostma >= min_discrimination]

    def export_difficulty_param_snapshot_wostma(self) -> str:
        """Serialize DifficultyParam workflow_state_machine registry state as JSON snapshot."""
        qbk_wostma_diffic_rows = [
            {
                "id": r.difficulty_param_id,
                "stage": r.question_bank_wostma_stage,
                "discrimination": r.discrimination_wostma,
                "score": r.compute_difficulty_param_score_wostma(),
            }
            for r in self._qbk_wostma_diffic_registry.values()
        ]
        return json.dumps({"domain": "question_bank", "module": "workflow_state_machine", "entity": "DifficultyParam", "rows": qbk_wostma_diffic_rows}, indent=2)
