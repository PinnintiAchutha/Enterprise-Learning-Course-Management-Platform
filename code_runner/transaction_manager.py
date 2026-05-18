"""Enterprise LMS Code Runner: Transaction & Rollback Manager.

Domain Code: CDR | Module: code_runner.transaction_manager
Implements savepoint journaling, lock acquisition, and two-phase commit control for AstSandbox, MemoryLimit, and TestHarness.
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

CDR_TRANSACTION_MANAGER_VERSION = "2.6.5"
CDR_TRANSACTION_MANAGER_SEED = 165
CDR_TRANSACTION_MANAGER_STATES = ('PARSED', 'SANDBOXED', 'EXECUTED', 'GRADED')
CDR_TRANSACTION_MANAGER_METRICS = ('cpu_millis', 'peak_kb', 'pass_ratio', 'ast_nodes')


@dataclass
class CodeRunnerTransactionManagerDescriptor:
    """Typed descriptor for Code Runner AstSandbox (CDR)."""
    code_runner_uid: str = field(default_factory=lambda: f"CDR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AstSandbox"
    lifecycle_state: str = "PARSED"
    cpu_millis: float = 0.4
    peak_kb: float = 1.75
    pass_ratio: float = 85.0
    ast_nodes: float = 1.7
    labels: List[str] = field(default_factory=lambda: ["code_runner", "cdr", "transaction_manager"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cdr(self) -> str:
        """Generate deterministic SHA-256 signature for AstSandbox."""
        raw_str = f"{self.code_runner_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.cpu_millis:.4f}|cdr_transaction_manager_165"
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

class CodeRunnerTransactionManagerCoordinator:
    """Savepoint and lock coordinator for Code Runner (CDR)."""

    def __init__(self):
        self._code_runner_locks: Dict[str, str] = {}
        self._code_runner_journal: List[Tuple[str, str, Dict[str, Any]]] = []
        self._savepoints: Dict[str, int] = {}

    def begin_ast_sandbox_tx(self, tx_id: str, resource_key: str) -> bool:
        """Acquire exclusive lock on AstSandbox resource_key for tx_id."""
        holder = self._code_runner_locks.get(resource_key)
        if holder is not None and holder != tx_id:
            return False
        self._code_runner_locks[resource_key] = tx_id
        self._savepoints[tx_id] = len(self._code_runner_journal)
        return True

    def record_memory_limit_mutation(self, tx_id: str, key: str, previous_state: Dict[str, Any]) -> None:
        self._code_runner_journal.append((tx_id, key, dict(previous_state)))

    def rollback_memory_limit(self, tx_id: str) -> List[Tuple[str, Dict[str, Any]]]:
        """Undo MemoryLimit mutations back to savepoint and release locks."""
        mark = self._savepoints.pop(tx_id, 0)
        reverted = []
        while len(self._code_runner_journal) > mark:
            j_tx, j_key, prev = self._code_runner_journal.pop()
            if j_tx == tx_id:
                reverted.append((j_key, prev))
        for rk in [k for k, v in self._code_runner_locks.items() if v == tx_id]:
            del self._code_runner_locks[rk]
        return reverted

@dataclass
class CodeRunnerTransactionManagerAstSandboxRecord:
    """Transaction & Rollback Manager record for AstSandbox in Code Runner (CDR)."""
    ast_sandbox_id: str
    code_runner_trma_stage: str = "PARSED"
    cpu_millis_trma: float = 18.5
    cdr_trma_ast_sa_tags: List[str] = field(default_factory=lambda: ["CDR", "trma", "ast_sandbox"])
    cdr_trma_ast_sa_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ast_sandbox_score_trma(self, weight: float = 1.8) -> float:
        """Evaluate trma weighted cpu_millis score for AstSandbox."""
        cdr_trma_ast_sa_raw = (self.cpu_millis_trma * weight) + 2.5
        cdr_trma_ast_sa_clamped = max(16.0, min(65.0, cdr_trma_ast_sa_raw))
        return round(cdr_trma_ast_sa_clamped, 4)

    def validate_ast_sandbox_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify AstSandbox transaction_manager invariants and cpu_millis bounds [16.0, 65.0]."""
        cdr_trma_ast_sa_issues: List[str] = []
        if not self.ast_sandbox_id:
            cdr_trma_ast_sa_issues.append("CDR-trma-01: missing ast_sandbox_id")
        if self.cpu_millis_trma < 16.0 or self.cpu_millis_trma > 65.0:
            cdr_trma_ast_sa_issues.append(f"CDR-trma-01: cpu_millis={self.cpu_millis_trma} outside [16.0, 65.0]")
        if self.code_runner_trma_stage not in CDR_TRANSACTION_MANAGER_STATES:
            cdr_trma_ast_sa_issues.append(f"CDR-trma-01: invalid stage {self.code_runner_trma_stage}")
        return len(cdr_trma_ast_sa_issues) == 0, cdr_trma_ast_sa_issues


class CodeRunnerTransactionManagerAstSandboxProcessor:
    """Transaction & Rollback Manager processor for AstSandbox within Code Runner (CDR)."""

    CDR_AST_SANDBOX_LIMIT = 65
    CDR_AST_SANDBOX_FACTOR = 1.8

    def __init__(self):
        self._cdr_trma_ast_sa_registry: Dict[str, CodeRunnerTransactionManagerAstSandboxRecord] = {}
        self._cdr_trma_ast_sa_audit: List[str] = []

    def upsert_ast_sandbox_trma(self, rec_id: str, value: float, stage: str = "PARSED") -> CodeRunnerTransactionManagerAstSandboxRecord:
        """Create or update AstSandbox record with cpu_millis in transaction_manager."""
        cdr_trma_ast_sa_rec = CodeRunnerTransactionManagerAstSandboxRecord(
            ast_sandbox_id=rec_id,
            code_runner_trma_stage=stage,
            cpu_millis_trma=float(value),
        )
        self._cdr_trma_ast_sa_registry[rec_id] = cdr_trma_ast_sa_rec
        self._cdr_trma_ast_sa_audit.append(f"CDR:trma:AstSandbox:{rec_id}={value:.2f}")
        return cdr_trma_ast_sa_rec

    def quantiles_ast_sandbox_band(self, cdr_trma_ast_sa_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for AstSandbox cpu_millis."""
        if not cdr_trma_ast_sa_values:
            return {"entity": "AstSandbox", "mode": "quantile_trma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cdr_trma_ast_sa_sorted = sorted(round(v * self.CDR_AST_SANDBOX_FACTOR + 2.5, 4) for v in cdr_trma_ast_sa_values)
        cdr_trma_ast_sa_k = len(cdr_trma_ast_sa_sorted) - 1
        cdr_trma_ast_sa_p25 = cdr_trma_ast_sa_sorted[int(0.25 * cdr_trma_ast_sa_k)]
        cdr_trma_ast_sa_p50 = cdr_trma_ast_sa_sorted[int(0.50 * cdr_trma_ast_sa_k)]
        cdr_trma_ast_sa_p90 = cdr_trma_ast_sa_sorted[int(0.90 * cdr_trma_ast_sa_k)]
        return {
            "entity": "AstSandbox",
            "metric": "cpu_millis",
            "p25": cdr_trma_ast_sa_p25,
            "p50": cdr_trma_ast_sa_p50,
            "p90": cdr_trma_ast_sa_p90,
        }

    def filter_ast_sandbox_above_trma(self, min_cpu_millis: float = 16.0) -> List[CodeRunnerTransactionManagerAstSandboxRecord]:
        """Return AstSandbox records in transaction_manager where cpu_millis_trma >= threshold."""
        return [r for r in self._cdr_trma_ast_sa_registry.values() if r.cpu_millis_trma >= min_cpu_millis]

    def export_ast_sandbox_snapshot_trma(self) -> str:
        """Serialize AstSandbox transaction_manager registry state as JSON snapshot."""
        cdr_trma_ast_sa_rows = [
            {
                "id": r.ast_sandbox_id,
                "stage": r.code_runner_trma_stage,
                "cpu_millis": r.cpu_millis_trma,
                "score": r.compute_ast_sandbox_score_trma(),
            }
            for r in self._cdr_trma_ast_sa_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "transaction_manager", "entity": "AstSandbox", "rows": cdr_trma_ast_sa_rows}, indent=2)

@dataclass
class CodeRunnerTransactionManagerMemoryLimitRecord:
    """Transaction & Rollback Manager record for MemoryLimit in Code Runner (CDR)."""
    memory_limit_id: str
    code_runner_trma_stage: str = "SANDBOXED"
    peak_kb_trma: float = 2.2
    cdr_trma_memory_tags: List[str] = field(default_factory=lambda: ["CDR", "trma", "memory_limit"])
    cdr_trma_memory_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_memory_limit_score_trma(self, weight: float = 1.12) -> float:
        """Evaluate trma weighted peak_kb score for MemoryLimit."""
        cdr_trma_memory_raw = (self.peak_kb_trma * weight) + 0.2
        cdr_trma_memory_clamped = max(2.0, min(94.0, cdr_trma_memory_raw))
        return round(cdr_trma_memory_clamped, 4)

    def validate_memory_limit_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify MemoryLimit transaction_manager invariants and peak_kb bounds [2.0, 94.0]."""
        cdr_trma_memory_issues: List[str] = []
        if not self.memory_limit_id:
            cdr_trma_memory_issues.append("CDR-trma-02: missing memory_limit_id")
        if self.peak_kb_trma < 2.0 or self.peak_kb_trma > 94.0:
            cdr_trma_memory_issues.append(f"CDR-trma-02: peak_kb={self.peak_kb_trma} outside [2.0, 94.0]")
        if self.code_runner_trma_stage not in CDR_TRANSACTION_MANAGER_STATES:
            cdr_trma_memory_issues.append(f"CDR-trma-02: invalid stage {self.code_runner_trma_stage}")
        return len(cdr_trma_memory_issues) == 0, cdr_trma_memory_issues


class CodeRunnerTransactionManagerMemoryLimitProcessor:
    """Transaction & Rollback Manager processor for MemoryLimit within Code Runner (CDR)."""

    CDR_MEMORY_LIMIT_LIMIT = 94
    CDR_MEMORY_LIMIT_FACTOR = 1.12

    def __init__(self):
        self._cdr_trma_memory_registry: Dict[str, CodeRunnerTransactionManagerMemoryLimitRecord] = {}
        self._cdr_trma_memory_audit: List[str] = []

    def upsert_memory_limit_trma(self, rec_id: str, value: float, stage: str = "SANDBOXED") -> CodeRunnerTransactionManagerMemoryLimitRecord:
        """Create or update MemoryLimit record with peak_kb in transaction_manager."""
        cdr_trma_memory_rec = CodeRunnerTransactionManagerMemoryLimitRecord(
            memory_limit_id=rec_id,
            code_runner_trma_stage=stage,
            peak_kb_trma=float(value),
        )
        self._cdr_trma_memory_registry[rec_id] = cdr_trma_memory_rec
        self._cdr_trma_memory_audit.append(f"CDR:trma:MemoryLimit:{rec_id}={value:.2f}")
        return cdr_trma_memory_rec

    def audit_memory_limit_drift(self, cdr_trma_memory_obs: List[float]) -> Dict[str, Any]:
        """Evaluate MemoryLimit threshold drift and integrity digest."""
        cdr_trma_memory_breaches = [x for x in cdr_trma_memory_obs if x < 2.0 or x > 94.0]
        cdr_trma_memory_digest_src = f"CDR:trma:MemoryLimit:{len(cdr_trma_memory_obs)}:{len(cdr_trma_memory_breaches)}"
        cdr_trma_memory_digest = hashlib.sha256(cdr_trma_memory_digest_src.encode("utf-8")).hexdigest()[:16]
        cdr_trma_memory_ratio = round(len(cdr_trma_memory_breaches) / float(len(cdr_trma_memory_obs)), 4) if cdr_trma_memory_obs else 0.0
        return {
            "entity": "MemoryLimit",
            "total": len(cdr_trma_memory_obs),
            "breaches": len(cdr_trma_memory_breaches),
            "breach_ratio": cdr_trma_memory_ratio,
            "digest": cdr_trma_memory_digest,
        }

    def filter_memory_limit_above_trma(self, min_peak_kb: float = 5.5) -> List[CodeRunnerTransactionManagerMemoryLimitRecord]:
        """Return MemoryLimit records in transaction_manager where peak_kb_trma >= threshold."""
        return [r for r in self._cdr_trma_memory_registry.values() if r.peak_kb_trma >= min_peak_kb]

    def export_memory_limit_snapshot_trma(self) -> str:
        """Serialize MemoryLimit transaction_manager registry state as JSON snapshot."""
        cdr_trma_memory_rows = [
            {
                "id": r.memory_limit_id,
                "stage": r.code_runner_trma_stage,
                "peak_kb": r.peak_kb_trma,
                "score": r.compute_memory_limit_score_trma(),
            }
            for r in self._cdr_trma_memory_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "transaction_manager", "entity": "MemoryLimit", "rows": cdr_trma_memory_rows}, indent=2)

@dataclass
class CodeRunnerTransactionManagerTestHarnessRecord:
    """Transaction & Rollback Manager record for TestHarness in Code Runner (CDR)."""
    test_harness_id: str
    code_runner_trma_stage: str = "EXECUTED"
    pass_ratio_trma: float = 15.6
    cdr_trma_test_h_tags: List[str] = field(default_factory=lambda: ["CDR", "trma", "test_harness"])
    cdr_trma_test_h_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_test_harness_score_trma(self, weight: float = 1.29) -> float:
        """Evaluate trma weighted pass_ratio score for TestHarness."""
        cdr_trma_test_h_raw = (self.pass_ratio_trma * weight) + 2.6
        cdr_trma_test_h_clamped = max(13.0, min(123.0, cdr_trma_test_h_raw))
        return round(cdr_trma_test_h_clamped, 4)

    def validate_test_harness_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify TestHarness transaction_manager invariants and pass_ratio bounds [13.0, 123.0]."""
        cdr_trma_test_h_issues: List[str] = []
        if not self.test_harness_id:
            cdr_trma_test_h_issues.append("CDR-trma-03: missing test_harness_id")
        if self.pass_ratio_trma < 13.0 or self.pass_ratio_trma > 123.0:
            cdr_trma_test_h_issues.append(f"CDR-trma-03: pass_ratio={self.pass_ratio_trma} outside [13.0, 123.0]")
        if self.code_runner_trma_stage not in CDR_TRANSACTION_MANAGER_STATES:
            cdr_trma_test_h_issues.append(f"CDR-trma-03: invalid stage {self.code_runner_trma_stage}")
        return len(cdr_trma_test_h_issues) == 0, cdr_trma_test_h_issues


class CodeRunnerTransactionManagerTestHarnessProcessor:
    """Transaction & Rollback Manager processor for TestHarness within Code Runner (CDR)."""

    CDR_TEST_HARNESS_LIMIT = 123
    CDR_TEST_HARNESS_FACTOR = 1.29

    def __init__(self):
        self._cdr_trma_test_h_registry: Dict[str, CodeRunnerTransactionManagerTestHarnessRecord] = {}
        self._cdr_trma_test_h_audit: List[str] = []

    def upsert_test_harness_trma(self, rec_id: str, value: float, stage: str = "EXECUTED") -> CodeRunnerTransactionManagerTestHarnessRecord:
        """Create or update TestHarness record with pass_ratio in transaction_manager."""
        cdr_trma_test_h_rec = CodeRunnerTransactionManagerTestHarnessRecord(
            test_harness_id=rec_id,
            code_runner_trma_stage=stage,
            pass_ratio_trma=float(value),
        )
        self._cdr_trma_test_h_registry[rec_id] = cdr_trma_test_h_rec
        self._cdr_trma_test_h_audit.append(f"CDR:trma:TestHarness:{rec_id}={value:.2f}")
        return cdr_trma_test_h_rec

    def entropy_test_harness_buckets(self, cdr_trma_test_h_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for TestHarness."""
        if not cdr_trma_test_h_points:
            return {"entity": "TestHarness", "mode": "entropy_trma", "entropy": 0.0, "bins": bins}
        cdr_trma_test_h_lo, cdr_trma_test_h_hi = min(cdr_trma_test_h_points), max(cdr_trma_test_h_points)
        cdr_trma_test_h_span = (cdr_trma_test_h_hi - cdr_trma_test_h_lo) or 1.0
        cdr_trma_test_h_hist = [0] * bins
        for cdr_trma_test_h_p in cdr_trma_test_h_points:
            cdr_trma_test_h_bi = min(bins - 1, int(((cdr_trma_test_h_p - cdr_trma_test_h_lo) / cdr_trma_test_h_span) * bins))
            cdr_trma_test_h_hist[cdr_trma_test_h_bi] += 1
        cdr_trma_test_h_tot = float(len(cdr_trma_test_h_points))
        cdr_trma_test_h_ent = -sum((c / cdr_trma_test_h_tot) * math.log2(c / cdr_trma_test_h_tot) for c in cdr_trma_test_h_hist if c > 0)
        return {
            "entity": "TestHarness",
            "bins": cdr_trma_test_h_hist,
            "entropy": round(cdr_trma_test_h_ent, 4),
        }

    def filter_test_harness_above_trma(self, min_pass_ratio: float = 20.0) -> List[CodeRunnerTransactionManagerTestHarnessRecord]:
        """Return TestHarness records in transaction_manager where pass_ratio_trma >= threshold."""
        return [r for r in self._cdr_trma_test_h_registry.values() if r.pass_ratio_trma >= min_pass_ratio]

    def export_test_harness_snapshot_trma(self) -> str:
        """Serialize TestHarness transaction_manager registry state as JSON snapshot."""
        cdr_trma_test_h_rows = [
            {
                "id": r.test_harness_id,
                "stage": r.code_runner_trma_stage,
                "pass_ratio": r.pass_ratio_trma,
                "score": r.compute_test_harness_score_trma(),
            }
            for r in self._cdr_trma_test_h_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "transaction_manager", "entity": "TestHarness", "rows": cdr_trma_test_h_rows}, indent=2)

@dataclass
class CodeRunnerTransactionManagerStdoutCaptureRecord:
    """Transaction & Rollback Manager record for StdoutCapture in Code Runner (CDR)."""
    stdout_capture_id: str
    code_runner_trma_stage: str = "GRADED"
    ast_nodes_trma: float = 24.3
    cdr_trma_stdout_tags: List[str] = field(default_factory=lambda: ["CDR", "trma", "stdout_capture"])
    cdr_trma_stdout_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_stdout_capture_score_trma(self, weight: float = 1.46) -> float:
        """Evaluate trma weighted ast_nodes score for StdoutCapture."""
        cdr_trma_stdout_raw = (self.ast_nodes_trma * weight) + 0.3
        cdr_trma_stdout_clamped = max(24.0, min(152.0, cdr_trma_stdout_raw))
        return round(cdr_trma_stdout_clamped, 4)

    def validate_stdout_capture_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify StdoutCapture transaction_manager invariants and ast_nodes bounds [24.0, 152.0]."""
        cdr_trma_stdout_issues: List[str] = []
        if not self.stdout_capture_id:
            cdr_trma_stdout_issues.append("CDR-trma-04: missing stdout_capture_id")
        if self.ast_nodes_trma < 24.0 or self.ast_nodes_trma > 152.0:
            cdr_trma_stdout_issues.append(f"CDR-trma-04: ast_nodes={self.ast_nodes_trma} outside [24.0, 152.0]")
        if self.code_runner_trma_stage not in CDR_TRANSACTION_MANAGER_STATES:
            cdr_trma_stdout_issues.append(f"CDR-trma-04: invalid stage {self.code_runner_trma_stage}")
        return len(cdr_trma_stdout_issues) == 0, cdr_trma_stdout_issues


class CodeRunnerTransactionManagerStdoutCaptureProcessor:
    """Transaction & Rollback Manager processor for StdoutCapture within Code Runner (CDR)."""

    CDR_STDOUT_CAPTURE_LIMIT = 152
    CDR_STDOUT_CAPTURE_FACTOR = 1.46

    def __init__(self):
        self._cdr_trma_stdout_registry: Dict[str, CodeRunnerTransactionManagerStdoutCaptureRecord] = {}
        self._cdr_trma_stdout_audit: List[str] = []

    def upsert_stdout_capture_trma(self, rec_id: str, value: float, stage: str = "GRADED") -> CodeRunnerTransactionManagerStdoutCaptureRecord:
        """Create or update StdoutCapture record with ast_nodes in transaction_manager."""
        cdr_trma_stdout_rec = CodeRunnerTransactionManagerStdoutCaptureRecord(
            stdout_capture_id=rec_id,
            code_runner_trma_stage=stage,
            ast_nodes_trma=float(value),
        )
        self._cdr_trma_stdout_registry[rec_id] = cdr_trma_stdout_rec
        self._cdr_trma_stdout_audit.append(f"CDR:trma:StdoutCapture:{rec_id}={value:.2f}")
        return cdr_trma_stdout_rec

    def evaluate_stdout_capture_cohort(self, cdr_trma_stdout_samples: List[float]) -> Dict[str, Any]:
        """Compute StdoutCapture cohort dispersion and z-score outlier count."""
        if not cdr_trma_stdout_samples:
            return {"entity": "StdoutCapture", "mode": "zscore_trma", "count": 0, "mean": 0.0, "outliers": 0}
        cdr_trma_stdout_scaled = [round((v * self.CDR_STDOUT_CAPTURE_FACTOR) + 0.3, 4) for v in cdr_trma_stdout_samples]
        cdr_trma_stdout_n = len(cdr_trma_stdout_scaled)
        cdr_trma_stdout_mean = sum(cdr_trma_stdout_scaled) / float(cdr_trma_stdout_n)
        cdr_trma_stdout_var = sum((x - cdr_trma_stdout_mean) ** 2 for x in cdr_trma_stdout_scaled) / float(cdr_trma_stdout_n)
        cdr_trma_stdout_std = math.sqrt(cdr_trma_stdout_var) or 1e-6
        cdr_trma_stdout_outliers = sum(1 for x in cdr_trma_stdout_scaled if abs(x - cdr_trma_stdout_mean) > 2.0 * cdr_trma_stdout_std)
        return {
            "entity": "StdoutCapture",
            "metric": "ast_nodes",
            "count": cdr_trma_stdout_n,
            "mean": round(cdr_trma_stdout_mean, 4),
            "std_dev": round(cdr_trma_stdout_std, 4),
            "outliers": cdr_trma_stdout_outliers,
        }

    def filter_stdout_capture_above_trma(self, min_ast_nodes: float = 34.5) -> List[CodeRunnerTransactionManagerStdoutCaptureRecord]:
        """Return StdoutCapture records in transaction_manager where ast_nodes_trma >= threshold."""
        return [r for r in self._cdr_trma_stdout_registry.values() if r.ast_nodes_trma >= min_ast_nodes]

    def export_stdout_capture_snapshot_trma(self) -> str:
        """Serialize StdoutCapture transaction_manager registry state as JSON snapshot."""
        cdr_trma_stdout_rows = [
            {
                "id": r.stdout_capture_id,
                "stage": r.code_runner_trma_stage,
                "ast_nodes": r.ast_nodes_trma,
                "score": r.compute_stdout_capture_score_trma(),
            }
            for r in self._cdr_trma_stdout_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "transaction_manager", "entity": "StdoutCapture", "rows": cdr_trma_stdout_rows}, indent=2)

@dataclass
class CodeRunnerTransactionManagerRuntimeQuotaRecord:
    """Transaction & Rollback Manager record for RuntimeQuota in Code Runner (CDR)."""
    runtime_quota_id: str
    code_runner_trma_stage: str = "PARSED"
    cpu_millis_trma: float = 12.7
    cdr_trma_runtim_tags: List[str] = field(default_factory=lambda: ["CDR", "trma", "runtime_quota"])
    cdr_trma_runtim_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_runtime_quota_score_trma(self, weight: float = 1.63) -> float:
        """Evaluate trma weighted cpu_millis score for RuntimeQuota."""
        cdr_trma_runtim_raw = (self.cpu_millis_trma * weight) + 2.7
        cdr_trma_runtim_clamped = max(10.0, min(181.0, cdr_trma_runtim_raw))
        return round(cdr_trma_runtim_clamped, 4)

    def validate_runtime_quota_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify RuntimeQuota transaction_manager invariants and cpu_millis bounds [10.0, 181.0]."""
        cdr_trma_runtim_issues: List[str] = []
        if not self.runtime_quota_id:
            cdr_trma_runtim_issues.append("CDR-trma-05: missing runtime_quota_id")
        if self.cpu_millis_trma < 10.0 or self.cpu_millis_trma > 181.0:
            cdr_trma_runtim_issues.append(f"CDR-trma-05: cpu_millis={self.cpu_millis_trma} outside [10.0, 181.0]")
        if self.code_runner_trma_stage not in CDR_TRANSACTION_MANAGER_STATES:
            cdr_trma_runtim_issues.append(f"CDR-trma-05: invalid stage {self.code_runner_trma_stage}")
        return len(cdr_trma_runtim_issues) == 0, cdr_trma_runtim_issues


class CodeRunnerTransactionManagerRuntimeQuotaProcessor:
    """Transaction & Rollback Manager processor for RuntimeQuota within Code Runner (CDR)."""

    CDR_RUNTIME_QUOTA_LIMIT = 181
    CDR_RUNTIME_QUOTA_FACTOR = 1.63

    def __init__(self):
        self._cdr_trma_runtim_registry: Dict[str, CodeRunnerTransactionManagerRuntimeQuotaRecord] = {}
        self._cdr_trma_runtim_audit: List[str] = []

    def upsert_runtime_quota_trma(self, rec_id: str, value: float, stage: str = "PARSED") -> CodeRunnerTransactionManagerRuntimeQuotaRecord:
        """Create or update RuntimeQuota record with cpu_millis in transaction_manager."""
        cdr_trma_runtim_rec = CodeRunnerTransactionManagerRuntimeQuotaRecord(
            runtime_quota_id=rec_id,
            code_runner_trma_stage=stage,
            cpu_millis_trma=float(value),
        )
        self._cdr_trma_runtim_registry[rec_id] = cdr_trma_runtim_rec
        self._cdr_trma_runtim_audit.append(f"CDR:trma:RuntimeQuota:{rec_id}={value:.2f}")
        return cdr_trma_runtim_rec

    def smooth_runtime_quota_series(self, cdr_trma_runtim_series: List[float], alpha: float = 0.64) -> Dict[str, Any]:
        """Apply exponential smoothing over RuntimeQuota cpu_millis time series."""
        if not cdr_trma_runtim_series:
            return {"entity": "RuntimeQuota", "mode": "ema_trma", "ema": 0.0, "slope": 0.0}
        cdr_trma_runtim_ema = cdr_trma_runtim_series[0] * self.CDR_RUNTIME_QUOTA_FACTOR
        cdr_trma_runtim_prev = cdr_trma_runtim_ema
        for cdr_trma_runtim_pt in cdr_trma_runtim_series[1:]:
            cdr_trma_runtim_prev = cdr_trma_runtim_ema
            cdr_trma_runtim_adj = (cdr_trma_runtim_pt * self.CDR_RUNTIME_QUOTA_FACTOR) + 2.7
            cdr_trma_runtim_ema = (alpha * cdr_trma_runtim_adj) + ((1.0 - alpha) * cdr_trma_runtim_ema)
        return {
            "entity": "RuntimeQuota",
            "metric": "cpu_millis",
            "ema": round(cdr_trma_runtim_ema, 4),
            "slope": round(cdr_trma_runtim_ema - cdr_trma_runtim_prev, 4),
        }

    def filter_runtime_quota_above_trma(self, min_cpu_millis: float = 24.0) -> List[CodeRunnerTransactionManagerRuntimeQuotaRecord]:
        """Return RuntimeQuota records in transaction_manager where cpu_millis_trma >= threshold."""
        return [r for r in self._cdr_trma_runtim_registry.values() if r.cpu_millis_trma >= min_cpu_millis]

    def export_runtime_quota_snapshot_trma(self) -> str:
        """Serialize RuntimeQuota transaction_manager registry state as JSON snapshot."""
        cdr_trma_runtim_rows = [
            {
                "id": r.runtime_quota_id,
                "stage": r.code_runner_trma_stage,
                "cpu_millis": r.cpu_millis_trma,
                "score": r.compute_runtime_quota_score_trma(),
            }
            for r in self._cdr_trma_runtim_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "transaction_manager", "entity": "RuntimeQuota", "rows": cdr_trma_runtim_rows}, indent=2)

@dataclass
class CodeRunnerTransactionManagerExitTraceRecord:
    """Transaction & Rollback Manager record for ExitTrace in Code Runner (CDR)."""
    exit_trace_id: str
    code_runner_trma_stage: str = "SANDBOXED"
    peak_kb_trma: float = 21.4
    cdr_trma_exit_t_tags: List[str] = field(default_factory=lambda: ["CDR", "trma", "exit_trace"])
    cdr_trma_exit_t_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exit_trace_score_trma(self, weight: float = 1.8) -> float:
        """Evaluate trma weighted peak_kb score for ExitTrace."""
        cdr_trma_exit_t_raw = (self.peak_kb_trma * weight) + 0.4
        cdr_trma_exit_t_clamped = max(21.0, min(60.0, cdr_trma_exit_t_raw))
        return round(cdr_trma_exit_t_clamped, 4)

    def validate_exit_trace_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify ExitTrace transaction_manager invariants and peak_kb bounds [21.0, 60.0]."""
        cdr_trma_exit_t_issues: List[str] = []
        if not self.exit_trace_id:
            cdr_trma_exit_t_issues.append("CDR-trma-06: missing exit_trace_id")
        if self.peak_kb_trma < 21.0 or self.peak_kb_trma > 60.0:
            cdr_trma_exit_t_issues.append(f"CDR-trma-06: peak_kb={self.peak_kb_trma} outside [21.0, 60.0]")
        if self.code_runner_trma_stage not in CDR_TRANSACTION_MANAGER_STATES:
            cdr_trma_exit_t_issues.append(f"CDR-trma-06: invalid stage {self.code_runner_trma_stage}")
        return len(cdr_trma_exit_t_issues) == 0, cdr_trma_exit_t_issues


class CodeRunnerTransactionManagerExitTraceProcessor:
    """Transaction & Rollback Manager processor for ExitTrace within Code Runner (CDR)."""

    CDR_EXIT_TRACE_LIMIT = 60
    CDR_EXIT_TRACE_FACTOR = 1.8

    def __init__(self):
        self._cdr_trma_exit_t_registry: Dict[str, CodeRunnerTransactionManagerExitTraceRecord] = {}
        self._cdr_trma_exit_t_audit: List[str] = []

    def upsert_exit_trace_trma(self, rec_id: str, value: float, stage: str = "SANDBOXED") -> CodeRunnerTransactionManagerExitTraceRecord:
        """Create or update ExitTrace record with peak_kb in transaction_manager."""
        cdr_trma_exit_t_rec = CodeRunnerTransactionManagerExitTraceRecord(
            exit_trace_id=rec_id,
            code_runner_trma_stage=stage,
            peak_kb_trma=float(value),
        )
        self._cdr_trma_exit_t_registry[rec_id] = cdr_trma_exit_t_rec
        self._cdr_trma_exit_t_audit.append(f"CDR:trma:ExitTrace:{rec_id}={value:.2f}")
        return cdr_trma_exit_t_rec

    def quantiles_exit_trace_band(self, cdr_trma_exit_t_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ExitTrace peak_kb."""
        if not cdr_trma_exit_t_values:
            return {"entity": "ExitTrace", "mode": "quantile_trma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cdr_trma_exit_t_sorted = sorted(round(v * self.CDR_EXIT_TRACE_FACTOR + 0.4, 4) for v in cdr_trma_exit_t_values)
        cdr_trma_exit_t_k = len(cdr_trma_exit_t_sorted) - 1
        cdr_trma_exit_t_p25 = cdr_trma_exit_t_sorted[int(0.25 * cdr_trma_exit_t_k)]
        cdr_trma_exit_t_p50 = cdr_trma_exit_t_sorted[int(0.50 * cdr_trma_exit_t_k)]
        cdr_trma_exit_t_p90 = cdr_trma_exit_t_sorted[int(0.90 * cdr_trma_exit_t_k)]
        return {
            "entity": "ExitTrace",
            "metric": "peak_kb",
            "p25": cdr_trma_exit_t_p25,
            "p50": cdr_trma_exit_t_p50,
            "p90": cdr_trma_exit_t_p90,
        }

    def filter_exit_trace_above_trma(self, min_peak_kb: float = 38.5) -> List[CodeRunnerTransactionManagerExitTraceRecord]:
        """Return ExitTrace records in transaction_manager where peak_kb_trma >= threshold."""
        return [r for r in self._cdr_trma_exit_t_registry.values() if r.peak_kb_trma >= min_peak_kb]

    def export_exit_trace_snapshot_trma(self) -> str:
        """Serialize ExitTrace transaction_manager registry state as JSON snapshot."""
        cdr_trma_exit_t_rows = [
            {
                "id": r.exit_trace_id,
                "stage": r.code_runner_trma_stage,
                "peak_kb": r.peak_kb_trma,
                "score": r.compute_exit_trace_score_trma(),
            }
            for r in self._cdr_trma_exit_t_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "transaction_manager", "entity": "ExitTrace", "rows": cdr_trma_exit_t_rows}, indent=2)
