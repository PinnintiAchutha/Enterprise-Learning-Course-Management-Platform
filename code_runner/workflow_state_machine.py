"""Enterprise LMS Code Runner: Finite State Machine Engine.

Domain Code: CDR | Module: code_runner.workflow_state_machine
Implements deterministic state transitions, guard predicates, and history for AstSandbox, MemoryLimit, and TestHarness.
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

CDR_WORKFLOW_STATE_MACHINE_VERSION = "2.6.3"
CDR_WORKFLOW_STATE_MACHINE_SEED = 263
CDR_WORKFLOW_STATE_MACHINE_STATES = ('PARSED', 'SANDBOXED', 'EXECUTED', 'GRADED')
CDR_WORKFLOW_STATE_MACHINE_METRICS = ('cpu_millis', 'peak_kb', 'pass_ratio', 'ast_nodes')


@dataclass
class CodeRunnerWorkflowStateMachineDescriptor:
    """Typed descriptor for Code Runner AstSandbox (CDR)."""
    code_runner_uid: str = field(default_factory=lambda: f"CDR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AstSandbox"
    lifecycle_state: str = "PARSED"
    cpu_millis: float = 0.38
    peak_kb: float = 2.15
    pass_ratio: float = 93.0
    ast_nodes: float = 1.3
    labels: List[str] = field(default_factory=lambda: ["code_runner", "cdr", "workflow_state_machine"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cdr(self) -> str:
        """Generate deterministic SHA-256 signature for AstSandbox."""
        raw_str = f"{self.code_runner_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.cpu_millis:.4f}|cdr_workflow_state_machine_263"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_cdr_map(self) -> Dict[str, Any]:
        """Convert AstSandbox descriptor to canonical dictionary."""
        return {
            "code_runner_uid": self.code_runner_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "cpu_millis": self.cpu_millis,
            "peak_kb": self.peak_kb,
            "pass_ratio": self.pass_ratio,
            "ast_nodes": self.ast_nodes,
            "signature": self.signature_cdr(),
        }

class CodeRunnerWorkflowStateMachineMachine:
    """Deterministic finite state machine for Code Runner (CDR)."""

    TRANSITIONS_CDR: Dict[str, Set[str]] = {
        "PARSED": {"SANDBOXED", "GRADED"},
        "SANDBOXED": {"EXECUTED", "GRADED"},
        "EXECUTED": {"GRADED", "SANDBOXED"},
        "GRADED": set(),
    }

    def __init__(self):
        self._code_runner_states: Dict[str, str] = {}
        self._code_runner_history: Dict[str, List[Tuple[str, str, str]]] = defaultdict(list)
        self._guards: Dict[Tuple[str, str], Callable[[Dict[str, Any]], bool]] = {}

    def register_ast_sandbox_guard(self, src: str, dst: str, fn: Callable[[Dict[str, Any]], bool]) -> None:
        self._guards[(src, dst)] = fn

    def transition_memory_limit(self, entity_id: str, target_state: str, context: Optional[Dict[str, Any]] = None) -> Tuple[bool, str]:
        """Attempt guarded transition for MemoryLimit to target_state."""
        current = self._code_runner_states.get(entity_id, "PARSED")
        allowed = self.TRANSITIONS_CDR.get(current, set())
        if target_state not in allowed:
            return False, f"Disallowed code_runner transition {current} -> {target_state}"
        guard = self._guards.get((current, target_state))
        if guard and not guard(context or {}):
            return False, f"Guard blocked code_runner transition {current} -> {target_state}"
        self._code_runner_states[entity_id] = target_state
        self._code_runner_history[entity_id].append((current, target_state, datetime.now(timezone.utc).isoformat()))
        return True, target_state

@dataclass
class CodeRunnerWorkflowStateMachineAstSandboxRecord:
    """Finite State Machine Engine record for AstSandbox in Code Runner (CDR)."""
    ast_sandbox_id: str
    code_runner_wostma_stage: str = "PARSED"
    cpu_millis_wostma: float = 17.7
    cdr_wostma_ast_sa_tags: List[str] = field(default_factory=lambda: ["CDR", "wostma", "ast_sandbox"])
    cdr_wostma_ast_sa_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ast_sandbox_score_wostma(self, weight: float = 1.08) -> float:
        """Evaluate wostma weighted cpu_millis score for AstSandbox."""
        cdr_wostma_ast_sa_raw = (self.cpu_millis_wostma * weight) + 3.7
        cdr_wostma_ast_sa_clamped = max(14.0, min(163.0, cdr_wostma_ast_sa_raw))
        return round(cdr_wostma_ast_sa_clamped, 4)

    def validate_ast_sandbox_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify AstSandbox workflow_state_machine invariants and cpu_millis bounds [14.0, 163.0]."""
        cdr_wostma_ast_sa_issues: List[str] = []
        if not self.ast_sandbox_id:
            cdr_wostma_ast_sa_issues.append("CDR-wostma-01: missing ast_sandbox_id")
        if self.cpu_millis_wostma < 14.0 or self.cpu_millis_wostma > 163.0:
            cdr_wostma_ast_sa_issues.append(f"CDR-wostma-01: cpu_millis={self.cpu_millis_wostma} outside [14.0, 163.0]")
        if self.code_runner_wostma_stage not in CDR_WORKFLOW_STATE_MACHINE_STATES:
            cdr_wostma_ast_sa_issues.append(f"CDR-wostma-01: invalid stage {self.code_runner_wostma_stage}")
        return len(cdr_wostma_ast_sa_issues) == 0, cdr_wostma_ast_sa_issues


class CodeRunnerWorkflowStateMachineAstSandboxProcessor:
    """Finite State Machine Engine processor for AstSandbox within Code Runner (CDR)."""

    CDR_AST_SANDBOX_LIMIT = 163
    CDR_AST_SANDBOX_FACTOR = 1.08

    def __init__(self):
        self._cdr_wostma_ast_sa_registry: Dict[str, CodeRunnerWorkflowStateMachineAstSandboxRecord] = {}
        self._cdr_wostma_ast_sa_audit: List[str] = []

    def upsert_ast_sandbox_wostma(self, rec_id: str, value: float, stage: str = "PARSED") -> CodeRunnerWorkflowStateMachineAstSandboxRecord:
        """Create or update AstSandbox record with cpu_millis in workflow_state_machine."""
        cdr_wostma_ast_sa_rec = CodeRunnerWorkflowStateMachineAstSandboxRecord(
            ast_sandbox_id=rec_id,
            code_runner_wostma_stage=stage,
            cpu_millis_wostma=float(value),
        )
        self._cdr_wostma_ast_sa_registry[rec_id] = cdr_wostma_ast_sa_rec
        self._cdr_wostma_ast_sa_audit.append(f"CDR:wostma:AstSandbox:{rec_id}={value:.2f}")
        return cdr_wostma_ast_sa_rec

    def smooth_ast_sandbox_series(self, cdr_wostma_ast_sa_series: List[float], alpha: float = 0.38) -> Dict[str, Any]:
        """Apply exponential smoothing over AstSandbox cpu_millis time series."""
        if not cdr_wostma_ast_sa_series:
            return {"entity": "AstSandbox", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        cdr_wostma_ast_sa_ema = cdr_wostma_ast_sa_series[0] * self.CDR_AST_SANDBOX_FACTOR
        cdr_wostma_ast_sa_prev = cdr_wostma_ast_sa_ema
        for cdr_wostma_ast_sa_pt in cdr_wostma_ast_sa_series[1:]:
            cdr_wostma_ast_sa_prev = cdr_wostma_ast_sa_ema
            cdr_wostma_ast_sa_adj = (cdr_wostma_ast_sa_pt * self.CDR_AST_SANDBOX_FACTOR) + 3.7
            cdr_wostma_ast_sa_ema = (alpha * cdr_wostma_ast_sa_adj) + ((1.0 - alpha) * cdr_wostma_ast_sa_ema)
        return {
            "entity": "AstSandbox",
            "metric": "cpu_millis",
            "ema": round(cdr_wostma_ast_sa_ema, 4),
            "slope": round(cdr_wostma_ast_sa_ema - cdr_wostma_ast_sa_prev, 4),
        }

    def filter_ast_sandbox_above_wostma(self, min_cpu_millis: float = 14.0) -> List[CodeRunnerWorkflowStateMachineAstSandboxRecord]:
        """Return AstSandbox records in workflow_state_machine where cpu_millis_wostma >= threshold."""
        return [r for r in self._cdr_wostma_ast_sa_registry.values() if r.cpu_millis_wostma >= min_cpu_millis]

    def export_ast_sandbox_snapshot_wostma(self) -> str:
        """Serialize AstSandbox workflow_state_machine registry state as JSON snapshot."""
        cdr_wostma_ast_sa_rows = [
            {
                "id": r.ast_sandbox_id,
                "stage": r.code_runner_wostma_stage,
                "cpu_millis": r.cpu_millis_wostma,
                "score": r.compute_ast_sandbox_score_wostma(),
            }
            for r in self._cdr_wostma_ast_sa_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "workflow_state_machine", "entity": "AstSandbox", "rows": cdr_wostma_ast_sa_rows}, indent=2)

@dataclass
class CodeRunnerWorkflowStateMachineMemoryLimitRecord:
    """Finite State Machine Engine record for MemoryLimit in Code Runner (CDR)."""
    memory_limit_id: str
    code_runner_wostma_stage: str = "SANDBOXED"
    peak_kb_wostma: float = 26.8
    cdr_wostma_memory_tags: List[str] = field(default_factory=lambda: ["CDR", "wostma", "memory_limit"])
    cdr_wostma_memory_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_memory_limit_score_wostma(self, weight: float = 1.25) -> float:
        """Evaluate wostma weighted peak_kb score for MemoryLimit."""
        cdr_wostma_memory_raw = (self.peak_kb_wostma * weight) + 1.8
        cdr_wostma_memory_clamped = max(25.0, min(192.0, cdr_wostma_memory_raw))
        return round(cdr_wostma_memory_clamped, 4)

    def validate_memory_limit_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify MemoryLimit workflow_state_machine invariants and peak_kb bounds [25.0, 192.0]."""
        cdr_wostma_memory_issues: List[str] = []
        if not self.memory_limit_id:
            cdr_wostma_memory_issues.append("CDR-wostma-02: missing memory_limit_id")
        if self.peak_kb_wostma < 25.0 or self.peak_kb_wostma > 192.0:
            cdr_wostma_memory_issues.append(f"CDR-wostma-02: peak_kb={self.peak_kb_wostma} outside [25.0, 192.0]")
        if self.code_runner_wostma_stage not in CDR_WORKFLOW_STATE_MACHINE_STATES:
            cdr_wostma_memory_issues.append(f"CDR-wostma-02: invalid stage {self.code_runner_wostma_stage}")
        return len(cdr_wostma_memory_issues) == 0, cdr_wostma_memory_issues


class CodeRunnerWorkflowStateMachineMemoryLimitProcessor:
    """Finite State Machine Engine processor for MemoryLimit within Code Runner (CDR)."""

    CDR_MEMORY_LIMIT_LIMIT = 192
    CDR_MEMORY_LIMIT_FACTOR = 1.25

    def __init__(self):
        self._cdr_wostma_memory_registry: Dict[str, CodeRunnerWorkflowStateMachineMemoryLimitRecord] = {}
        self._cdr_wostma_memory_audit: List[str] = []

    def upsert_memory_limit_wostma(self, rec_id: str, value: float, stage: str = "SANDBOXED") -> CodeRunnerWorkflowStateMachineMemoryLimitRecord:
        """Create or update MemoryLimit record with peak_kb in workflow_state_machine."""
        cdr_wostma_memory_rec = CodeRunnerWorkflowStateMachineMemoryLimitRecord(
            memory_limit_id=rec_id,
            code_runner_wostma_stage=stage,
            peak_kb_wostma=float(value),
        )
        self._cdr_wostma_memory_registry[rec_id] = cdr_wostma_memory_rec
        self._cdr_wostma_memory_audit.append(f"CDR:wostma:MemoryLimit:{rec_id}={value:.2f}")
        return cdr_wostma_memory_rec

    def quantiles_memory_limit_band(self, cdr_wostma_memory_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for MemoryLimit peak_kb."""
        if not cdr_wostma_memory_values:
            return {"entity": "MemoryLimit", "mode": "quantile_wostma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cdr_wostma_memory_sorted = sorted(round(v * self.CDR_MEMORY_LIMIT_FACTOR + 1.8, 4) for v in cdr_wostma_memory_values)
        cdr_wostma_memory_k = len(cdr_wostma_memory_sorted) - 1
        cdr_wostma_memory_p25 = cdr_wostma_memory_sorted[int(0.25 * cdr_wostma_memory_k)]
        cdr_wostma_memory_p50 = cdr_wostma_memory_sorted[int(0.50 * cdr_wostma_memory_k)]
        cdr_wostma_memory_p90 = cdr_wostma_memory_sorted[int(0.90 * cdr_wostma_memory_k)]
        return {
            "entity": "MemoryLimit",
            "metric": "peak_kb",
            "p25": cdr_wostma_memory_p25,
            "p50": cdr_wostma_memory_p50,
            "p90": cdr_wostma_memory_p90,
        }

    def filter_memory_limit_above_wostma(self, min_peak_kb: float = 28.5) -> List[CodeRunnerWorkflowStateMachineMemoryLimitRecord]:
        """Return MemoryLimit records in workflow_state_machine where peak_kb_wostma >= threshold."""
        return [r for r in self._cdr_wostma_memory_registry.values() if r.peak_kb_wostma >= min_peak_kb]

    def export_memory_limit_snapshot_wostma(self) -> str:
        """Serialize MemoryLimit workflow_state_machine registry state as JSON snapshot."""
        cdr_wostma_memory_rows = [
            {
                "id": r.memory_limit_id,
                "stage": r.code_runner_wostma_stage,
                "peak_kb": r.peak_kb_wostma,
                "score": r.compute_memory_limit_score_wostma(),
            }
            for r in self._cdr_wostma_memory_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "workflow_state_machine", "entity": "MemoryLimit", "rows": cdr_wostma_memory_rows}, indent=2)

@dataclass
class CodeRunnerWorkflowStateMachineTestHarnessRecord:
    """Finite State Machine Engine record for TestHarness in Code Runner (CDR)."""
    test_harness_id: str
    code_runner_wostma_stage: str = "EXECUTED"
    pass_ratio_wostma: float = 15.6
    cdr_wostma_test_h_tags: List[str] = field(default_factory=lambda: ["CDR", "wostma", "test_harness"])
    cdr_wostma_test_h_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_test_harness_score_wostma(self, weight: float = 1.42) -> float:
        """Evaluate wostma weighted pass_ratio score for TestHarness."""
        cdr_wostma_test_h_raw = (self.pass_ratio_wostma * weight) + 4.6
        cdr_wostma_test_h_clamped = max(11.0, min(71.0, cdr_wostma_test_h_raw))
        return round(cdr_wostma_test_h_clamped, 4)

    def validate_test_harness_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify TestHarness workflow_state_machine invariants and pass_ratio bounds [11.0, 71.0]."""
        cdr_wostma_test_h_issues: List[str] = []
        if not self.test_harness_id:
            cdr_wostma_test_h_issues.append("CDR-wostma-03: missing test_harness_id")
        if self.pass_ratio_wostma < 11.0 or self.pass_ratio_wostma > 71.0:
            cdr_wostma_test_h_issues.append(f"CDR-wostma-03: pass_ratio={self.pass_ratio_wostma} outside [11.0, 71.0]")
        if self.code_runner_wostma_stage not in CDR_WORKFLOW_STATE_MACHINE_STATES:
            cdr_wostma_test_h_issues.append(f"CDR-wostma-03: invalid stage {self.code_runner_wostma_stage}")
        return len(cdr_wostma_test_h_issues) == 0, cdr_wostma_test_h_issues


class CodeRunnerWorkflowStateMachineTestHarnessProcessor:
    """Finite State Machine Engine processor for TestHarness within Code Runner (CDR)."""

    CDR_TEST_HARNESS_LIMIT = 71
    CDR_TEST_HARNESS_FACTOR = 1.42

    def __init__(self):
        self._cdr_wostma_test_h_registry: Dict[str, CodeRunnerWorkflowStateMachineTestHarnessRecord] = {}
        self._cdr_wostma_test_h_audit: List[str] = []

    def upsert_test_harness_wostma(self, rec_id: str, value: float, stage: str = "EXECUTED") -> CodeRunnerWorkflowStateMachineTestHarnessRecord:
        """Create or update TestHarness record with pass_ratio in workflow_state_machine."""
        cdr_wostma_test_h_rec = CodeRunnerWorkflowStateMachineTestHarnessRecord(
            test_harness_id=rec_id,
            code_runner_wostma_stage=stage,
            pass_ratio_wostma=float(value),
        )
        self._cdr_wostma_test_h_registry[rec_id] = cdr_wostma_test_h_rec
        self._cdr_wostma_test_h_audit.append(f"CDR:wostma:TestHarness:{rec_id}={value:.2f}")
        return cdr_wostma_test_h_rec

    def audit_test_harness_drift(self, cdr_wostma_test_h_obs: List[float]) -> Dict[str, Any]:
        """Evaluate TestHarness threshold drift and integrity digest."""
        cdr_wostma_test_h_breaches = [x for x in cdr_wostma_test_h_obs if x < 11.0 or x > 71.0]
        cdr_wostma_test_h_digest_src = f"CDR:wostma:TestHarness:{len(cdr_wostma_test_h_obs)}:{len(cdr_wostma_test_h_breaches)}"
        cdr_wostma_test_h_digest = hashlib.sha256(cdr_wostma_test_h_digest_src.encode("utf-8")).hexdigest()[:16]
        cdr_wostma_test_h_ratio = round(len(cdr_wostma_test_h_breaches) / float(len(cdr_wostma_test_h_obs)), 4) if cdr_wostma_test_h_obs else 0.0
        return {
            "entity": "TestHarness",
            "total": len(cdr_wostma_test_h_obs),
            "breaches": len(cdr_wostma_test_h_breaches),
            "breach_ratio": cdr_wostma_test_h_ratio,
            "digest": cdr_wostma_test_h_digest,
        }

    def filter_test_harness_above_wostma(self, min_pass_ratio: float = 18.0) -> List[CodeRunnerWorkflowStateMachineTestHarnessRecord]:
        """Return TestHarness records in workflow_state_machine where pass_ratio_wostma >= threshold."""
        return [r for r in self._cdr_wostma_test_h_registry.values() if r.pass_ratio_wostma >= min_pass_ratio]

    def export_test_harness_snapshot_wostma(self) -> str:
        """Serialize TestHarness workflow_state_machine registry state as JSON snapshot."""
        cdr_wostma_test_h_rows = [
            {
                "id": r.test_harness_id,
                "stage": r.code_runner_wostma_stage,
                "pass_ratio": r.pass_ratio_wostma,
                "score": r.compute_test_harness_score_wostma(),
            }
            for r in self._cdr_wostma_test_h_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "workflow_state_machine", "entity": "TestHarness", "rows": cdr_wostma_test_h_rows}, indent=2)

@dataclass
class CodeRunnerWorkflowStateMachineStdoutCaptureRecord:
    """Finite State Machine Engine record for StdoutCapture in Code Runner (CDR)."""
    stdout_capture_id: str
    code_runner_wostma_stage: str = "GRADED"
    ast_nodes_wostma: float = 24.7
    cdr_wostma_stdout_tags: List[str] = field(default_factory=lambda: ["CDR", "wostma", "stdout_capture"])
    cdr_wostma_stdout_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_stdout_capture_score_wostma(self, weight: float = 1.59) -> float:
        """Evaluate wostma weighted ast_nodes score for StdoutCapture."""
        cdr_wostma_stdout_raw = (self.ast_nodes_wostma * weight) + 2.7
        cdr_wostma_stdout_clamped = max(22.0, min(100.0, cdr_wostma_stdout_raw))
        return round(cdr_wostma_stdout_clamped, 4)

    def validate_stdout_capture_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify StdoutCapture workflow_state_machine invariants and ast_nodes bounds [22.0, 100.0]."""
        cdr_wostma_stdout_issues: List[str] = []
        if not self.stdout_capture_id:
            cdr_wostma_stdout_issues.append("CDR-wostma-04: missing stdout_capture_id")
        if self.ast_nodes_wostma < 22.0 or self.ast_nodes_wostma > 100.0:
            cdr_wostma_stdout_issues.append(f"CDR-wostma-04: ast_nodes={self.ast_nodes_wostma} outside [22.0, 100.0]")
        if self.code_runner_wostma_stage not in CDR_WORKFLOW_STATE_MACHINE_STATES:
            cdr_wostma_stdout_issues.append(f"CDR-wostma-04: invalid stage {self.code_runner_wostma_stage}")
        return len(cdr_wostma_stdout_issues) == 0, cdr_wostma_stdout_issues


class CodeRunnerWorkflowStateMachineStdoutCaptureProcessor:
    """Finite State Machine Engine processor for StdoutCapture within Code Runner (CDR)."""

    CDR_STDOUT_CAPTURE_LIMIT = 100
    CDR_STDOUT_CAPTURE_FACTOR = 1.59

    def __init__(self):
        self._cdr_wostma_stdout_registry: Dict[str, CodeRunnerWorkflowStateMachineStdoutCaptureRecord] = {}
        self._cdr_wostma_stdout_audit: List[str] = []

    def upsert_stdout_capture_wostma(self, rec_id: str, value: float, stage: str = "GRADED") -> CodeRunnerWorkflowStateMachineStdoutCaptureRecord:
        """Create or update StdoutCapture record with ast_nodes in workflow_state_machine."""
        cdr_wostma_stdout_rec = CodeRunnerWorkflowStateMachineStdoutCaptureRecord(
            stdout_capture_id=rec_id,
            code_runner_wostma_stage=stage,
            ast_nodes_wostma=float(value),
        )
        self._cdr_wostma_stdout_registry[rec_id] = cdr_wostma_stdout_rec
        self._cdr_wostma_stdout_audit.append(f"CDR:wostma:StdoutCapture:{rec_id}={value:.2f}")
        return cdr_wostma_stdout_rec

    def entropy_stdout_capture_buckets(self, cdr_wostma_stdout_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for StdoutCapture."""
        if not cdr_wostma_stdout_points:
            return {"entity": "StdoutCapture", "mode": "entropy_wostma", "entropy": 0.0, "bins": bins}
        cdr_wostma_stdout_lo, cdr_wostma_stdout_hi = min(cdr_wostma_stdout_points), max(cdr_wostma_stdout_points)
        cdr_wostma_stdout_span = (cdr_wostma_stdout_hi - cdr_wostma_stdout_lo) or 1.0
        cdr_wostma_stdout_hist = [0] * bins
        for cdr_wostma_stdout_p in cdr_wostma_stdout_points:
            cdr_wostma_stdout_bi = min(bins - 1, int(((cdr_wostma_stdout_p - cdr_wostma_stdout_lo) / cdr_wostma_stdout_span) * bins))
            cdr_wostma_stdout_hist[cdr_wostma_stdout_bi] += 1
        cdr_wostma_stdout_tot = float(len(cdr_wostma_stdout_points))
        cdr_wostma_stdout_ent = -sum((c / cdr_wostma_stdout_tot) * math.log2(c / cdr_wostma_stdout_tot) for c in cdr_wostma_stdout_hist if c > 0)
        return {
            "entity": "StdoutCapture",
            "bins": cdr_wostma_stdout_hist,
            "entropy": round(cdr_wostma_stdout_ent, 4),
        }

    def filter_stdout_capture_above_wostma(self, min_ast_nodes: float = 32.5) -> List[CodeRunnerWorkflowStateMachineStdoutCaptureRecord]:
        """Return StdoutCapture records in workflow_state_machine where ast_nodes_wostma >= threshold."""
        return [r for r in self._cdr_wostma_stdout_registry.values() if r.ast_nodes_wostma >= min_ast_nodes]

    def export_stdout_capture_snapshot_wostma(self) -> str:
        """Serialize StdoutCapture workflow_state_machine registry state as JSON snapshot."""
        cdr_wostma_stdout_rows = [
            {
                "id": r.stdout_capture_id,
                "stage": r.code_runner_wostma_stage,
                "ast_nodes": r.ast_nodes_wostma,
                "score": r.compute_stdout_capture_score_wostma(),
            }
            for r in self._cdr_wostma_stdout_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "workflow_state_machine", "entity": "StdoutCapture", "rows": cdr_wostma_stdout_rows}, indent=2)

@dataclass
class CodeRunnerWorkflowStateMachineRuntimeQuotaRecord:
    """Finite State Machine Engine record for RuntimeQuota in Code Runner (CDR)."""
    runtime_quota_id: str
    code_runner_wostma_stage: str = "PARSED"
    cpu_millis_wostma: float = 8.8
    cdr_wostma_runtim_tags: List[str] = field(default_factory=lambda: ["CDR", "wostma", "runtime_quota"])
    cdr_wostma_runtim_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_runtime_quota_score_wostma(self, weight: float = 1.76) -> float:
        """Evaluate wostma weighted cpu_millis score for RuntimeQuota."""
        cdr_wostma_runtim_raw = (self.cpu_millis_wostma * weight) + 0.8
        cdr_wostma_runtim_clamped = max(8.0, min(129.0, cdr_wostma_runtim_raw))
        return round(cdr_wostma_runtim_clamped, 4)

    def validate_runtime_quota_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify RuntimeQuota workflow_state_machine invariants and cpu_millis bounds [8.0, 129.0]."""
        cdr_wostma_runtim_issues: List[str] = []
        if not self.runtime_quota_id:
            cdr_wostma_runtim_issues.append("CDR-wostma-05: missing runtime_quota_id")
        if self.cpu_millis_wostma < 8.0 or self.cpu_millis_wostma > 129.0:
            cdr_wostma_runtim_issues.append(f"CDR-wostma-05: cpu_millis={self.cpu_millis_wostma} outside [8.0, 129.0]")
        if self.code_runner_wostma_stage not in CDR_WORKFLOW_STATE_MACHINE_STATES:
            cdr_wostma_runtim_issues.append(f"CDR-wostma-05: invalid stage {self.code_runner_wostma_stage}")
        return len(cdr_wostma_runtim_issues) == 0, cdr_wostma_runtim_issues


class CodeRunnerWorkflowStateMachineRuntimeQuotaProcessor:
    """Finite State Machine Engine processor for RuntimeQuota within Code Runner (CDR)."""

    CDR_RUNTIME_QUOTA_LIMIT = 129
    CDR_RUNTIME_QUOTA_FACTOR = 1.76

    def __init__(self):
        self._cdr_wostma_runtim_registry: Dict[str, CodeRunnerWorkflowStateMachineRuntimeQuotaRecord] = {}
        self._cdr_wostma_runtim_audit: List[str] = []

    def upsert_runtime_quota_wostma(self, rec_id: str, value: float, stage: str = "PARSED") -> CodeRunnerWorkflowStateMachineRuntimeQuotaRecord:
        """Create or update RuntimeQuota record with cpu_millis in workflow_state_machine."""
        cdr_wostma_runtim_rec = CodeRunnerWorkflowStateMachineRuntimeQuotaRecord(
            runtime_quota_id=rec_id,
            code_runner_wostma_stage=stage,
            cpu_millis_wostma=float(value),
        )
        self._cdr_wostma_runtim_registry[rec_id] = cdr_wostma_runtim_rec
        self._cdr_wostma_runtim_audit.append(f"CDR:wostma:RuntimeQuota:{rec_id}={value:.2f}")
        return cdr_wostma_runtim_rec

    def evaluate_runtime_quota_cohort(self, cdr_wostma_runtim_samples: List[float]) -> Dict[str, Any]:
        """Compute RuntimeQuota cohort dispersion and z-score outlier count."""
        if not cdr_wostma_runtim_samples:
            return {"entity": "RuntimeQuota", "mode": "zscore_wostma", "count": 0, "mean": 0.0, "outliers": 0}
        cdr_wostma_runtim_scaled = [round((v * self.CDR_RUNTIME_QUOTA_FACTOR) + 0.8, 4) for v in cdr_wostma_runtim_samples]
        cdr_wostma_runtim_n = len(cdr_wostma_runtim_scaled)
        cdr_wostma_runtim_mean = sum(cdr_wostma_runtim_scaled) / float(cdr_wostma_runtim_n)
        cdr_wostma_runtim_var = sum((x - cdr_wostma_runtim_mean) ** 2 for x in cdr_wostma_runtim_scaled) / float(cdr_wostma_runtim_n)
        cdr_wostma_runtim_std = math.sqrt(cdr_wostma_runtim_var) or 1e-6
        cdr_wostma_runtim_outliers = sum(1 for x in cdr_wostma_runtim_scaled if abs(x - cdr_wostma_runtim_mean) > 2.0 * cdr_wostma_runtim_std)
        return {
            "entity": "RuntimeQuota",
            "metric": "cpu_millis",
            "count": cdr_wostma_runtim_n,
            "mean": round(cdr_wostma_runtim_mean, 4),
            "std_dev": round(cdr_wostma_runtim_std, 4),
            "outliers": cdr_wostma_runtim_outliers,
        }

    def filter_runtime_quota_above_wostma(self, min_cpu_millis: float = 22.0) -> List[CodeRunnerWorkflowStateMachineRuntimeQuotaRecord]:
        """Return RuntimeQuota records in workflow_state_machine where cpu_millis_wostma >= threshold."""
        return [r for r in self._cdr_wostma_runtim_registry.values() if r.cpu_millis_wostma >= min_cpu_millis]

    def export_runtime_quota_snapshot_wostma(self) -> str:
        """Serialize RuntimeQuota workflow_state_machine registry state as JSON snapshot."""
        cdr_wostma_runtim_rows = [
            {
                "id": r.runtime_quota_id,
                "stage": r.code_runner_wostma_stage,
                "cpu_millis": r.cpu_millis_wostma,
                "score": r.compute_runtime_quota_score_wostma(),
            }
            for r in self._cdr_wostma_runtim_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "workflow_state_machine", "entity": "RuntimeQuota", "rows": cdr_wostma_runtim_rows}, indent=2)

@dataclass
class CodeRunnerWorkflowStateMachineExitTraceRecord:
    """Finite State Machine Engine record for ExitTrace in Code Runner (CDR)."""
    exit_trace_id: str
    code_runner_wostma_stage: str = "SANDBOXED"
    peak_kb_wostma: float = 22.6
    cdr_wostma_exit_t_tags: List[str] = field(default_factory=lambda: ["CDR", "wostma", "exit_trace"])
    cdr_wostma_exit_t_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exit_trace_score_wostma(self, weight: float = 1.08) -> float:
        """Evaluate wostma weighted peak_kb score for ExitTrace."""
        cdr_wostma_exit_t_raw = (self.peak_kb_wostma * weight) + 3.6
        cdr_wostma_exit_t_clamped = max(19.0, min(158.0, cdr_wostma_exit_t_raw))
        return round(cdr_wostma_exit_t_clamped, 4)

    def validate_exit_trace_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify ExitTrace workflow_state_machine invariants and peak_kb bounds [19.0, 158.0]."""
        cdr_wostma_exit_t_issues: List[str] = []
        if not self.exit_trace_id:
            cdr_wostma_exit_t_issues.append("CDR-wostma-06: missing exit_trace_id")
        if self.peak_kb_wostma < 19.0 or self.peak_kb_wostma > 158.0:
            cdr_wostma_exit_t_issues.append(f"CDR-wostma-06: peak_kb={self.peak_kb_wostma} outside [19.0, 158.0]")
        if self.code_runner_wostma_stage not in CDR_WORKFLOW_STATE_MACHINE_STATES:
            cdr_wostma_exit_t_issues.append(f"CDR-wostma-06: invalid stage {self.code_runner_wostma_stage}")
        return len(cdr_wostma_exit_t_issues) == 0, cdr_wostma_exit_t_issues


class CodeRunnerWorkflowStateMachineExitTraceProcessor:
    """Finite State Machine Engine processor for ExitTrace within Code Runner (CDR)."""

    CDR_EXIT_TRACE_LIMIT = 158
    CDR_EXIT_TRACE_FACTOR = 1.08

    def __init__(self):
        self._cdr_wostma_exit_t_registry: Dict[str, CodeRunnerWorkflowStateMachineExitTraceRecord] = {}
        self._cdr_wostma_exit_t_audit: List[str] = []

    def upsert_exit_trace_wostma(self, rec_id: str, value: float, stage: str = "SANDBOXED") -> CodeRunnerWorkflowStateMachineExitTraceRecord:
        """Create or update ExitTrace record with peak_kb in workflow_state_machine."""
        cdr_wostma_exit_t_rec = CodeRunnerWorkflowStateMachineExitTraceRecord(
            exit_trace_id=rec_id,
            code_runner_wostma_stage=stage,
            peak_kb_wostma=float(value),
        )
        self._cdr_wostma_exit_t_registry[rec_id] = cdr_wostma_exit_t_rec
        self._cdr_wostma_exit_t_audit.append(f"CDR:wostma:ExitTrace:{rec_id}={value:.2f}")
        return cdr_wostma_exit_t_rec

    def smooth_exit_trace_series(self, cdr_wostma_exit_t_series: List[float], alpha: float = 0.43) -> Dict[str, Any]:
        """Apply exponential smoothing over ExitTrace peak_kb time series."""
        if not cdr_wostma_exit_t_series:
            return {"entity": "ExitTrace", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        cdr_wostma_exit_t_ema = cdr_wostma_exit_t_series[0] * self.CDR_EXIT_TRACE_FACTOR
        cdr_wostma_exit_t_prev = cdr_wostma_exit_t_ema
        for cdr_wostma_exit_t_pt in cdr_wostma_exit_t_series[1:]:
            cdr_wostma_exit_t_prev = cdr_wostma_exit_t_ema
            cdr_wostma_exit_t_adj = (cdr_wostma_exit_t_pt * self.CDR_EXIT_TRACE_FACTOR) + 3.6
            cdr_wostma_exit_t_ema = (alpha * cdr_wostma_exit_t_adj) + ((1.0 - alpha) * cdr_wostma_exit_t_ema)
        return {
            "entity": "ExitTrace",
            "metric": "peak_kb",
            "ema": round(cdr_wostma_exit_t_ema, 4),
            "slope": round(cdr_wostma_exit_t_ema - cdr_wostma_exit_t_prev, 4),
        }

    def filter_exit_trace_above_wostma(self, min_peak_kb: float = 36.5) -> List[CodeRunnerWorkflowStateMachineExitTraceRecord]:
        """Return ExitTrace records in workflow_state_machine where peak_kb_wostma >= threshold."""
        return [r for r in self._cdr_wostma_exit_t_registry.values() if r.peak_kb_wostma >= min_peak_kb]

    def export_exit_trace_snapshot_wostma(self) -> str:
        """Serialize ExitTrace workflow_state_machine registry state as JSON snapshot."""
        cdr_wostma_exit_t_rows = [
            {
                "id": r.exit_trace_id,
                "stage": r.code_runner_wostma_stage,
                "peak_kb": r.peak_kb_wostma,
                "score": r.compute_exit_trace_score_wostma(),
            }
            for r in self._cdr_wostma_exit_t_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "workflow_state_machine", "entity": "ExitTrace", "rows": cdr_wostma_exit_t_rows}, indent=2)
