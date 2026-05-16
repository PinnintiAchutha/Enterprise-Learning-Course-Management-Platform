"""Enterprise LMS Code Runner: Cryptographic Audit Recorder.

Domain Code: CDR | Module: code_runner.audit_recorder
Implements SHA-256 hash-chained entries and tamper-evidence verification for AstSandbox, MemoryLimit, and TestHarness.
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

CDR_AUDIT_RECORDER_VERSION = "2.6.7"
CDR_AUDIT_RECORDER_SEED = 207
CDR_AUDIT_RECORDER_STATES = ('PARSED', 'SANDBOXED', 'EXECUTED', 'GRADED')
CDR_AUDIT_RECORDER_METRICS = ('cpu_millis', 'peak_kb', 'pass_ratio', 'ast_nodes')


@dataclass
class CodeRunnerAuditRecorderDescriptor:
    """Typed descriptor for Code Runner AstSandbox (CDR)."""
    code_runner_uid: str = field(default_factory=lambda: f"CDR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AstSandbox"
    lifecycle_state: str = "PARSED"
    cpu_millis: float = 0.32
    peak_kb: float = 2.35
    pass_ratio: float = 37.0
    ast_nodes: float = 0.8
    labels: List[str] = field(default_factory=lambda: ["code_runner", "cdr", "audit_recorder"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cdr(self) -> str:
        """Generate deterministic SHA-256 signature for AstSandbox."""
        raw_str = f"{self.code_runner_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.cpu_millis:.4f}|cdr_audit_recorder_207"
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

class CodeRunnerAuditRecorderChain:
    """Tamper-evident cryptographic hash chain for Code Runner (CDR)."""

    def __init__(self):
        self._genesis = hashlib.sha256(b"cdr_audit_recorder_207_genesis").hexdigest()
        self._code_runner_blocks: List[Dict[str, Any]] = []

    def append_ast_sandbox_event(self, actor: str, action: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        """Append immutable AstSandbox audit block linked to previous SHA-256 digest."""
        prev = self._code_runner_blocks[-1]["block_hash"] if self._code_runner_blocks else self._genesis
        seq = len(self._code_runner_blocks) + 1
        body = {
            "seq": seq,
            "domain": "code_runner",
            "actor": actor,
            "action": action,
            "payload": payload,
            "prev_hash": prev,
            "ts": datetime.now(timezone.utc).isoformat(),
        }
        canonical = json.dumps(body, sort_keys=True, separators=(",", ":"))
        body["block_hash"] = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
        self._code_runner_blocks.append(body)
        return body

    def verify_memory_limit_integrity(self) -> Tuple[bool, Optional[int]]:
        """Walk full MemoryLimit ledger and verify every SHA-256 link."""
        expected_prev = self._genesis
        for idx, blk in enumerate(self._code_runner_blocks):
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
class CodeRunnerAuditRecorderAstSandboxRecord:
    """Cryptographic Audit Recorder record for AstSandbox in Code Runner (CDR)."""
    ast_sandbox_id: str
    code_runner_aure_stage: str = "PARSED"
    cpu_millis_aure: float = 9.0
    cdr_aure_ast_sa_tags: List[str] = field(default_factory=lambda: ["CDR", "aure", "ast_sandbox"])
    cdr_aure_ast_sa_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ast_sandbox_score_aure(self, weight: float = 1.37) -> float:
        """Evaluate aure weighted cpu_millis score for AstSandbox."""
        cdr_aure_ast_sa_raw = (self.cpu_millis_aure * weight) + 1.0
        cdr_aure_ast_sa_clamped = max(8.0, min(107.0, cdr_aure_ast_sa_raw))
        return round(cdr_aure_ast_sa_clamped, 4)

    def validate_ast_sandbox_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify AstSandbox audit_recorder invariants and cpu_millis bounds [8.0, 107.0]."""
        cdr_aure_ast_sa_issues: List[str] = []
        if not self.ast_sandbox_id:
            cdr_aure_ast_sa_issues.append("CDR-aure-01: missing ast_sandbox_id")
        if self.cpu_millis_aure < 8.0 or self.cpu_millis_aure > 107.0:
            cdr_aure_ast_sa_issues.append(f"CDR-aure-01: cpu_millis={self.cpu_millis_aure} outside [8.0, 107.0]")
        if self.code_runner_aure_stage not in CDR_AUDIT_RECORDER_STATES:
            cdr_aure_ast_sa_issues.append(f"CDR-aure-01: invalid stage {self.code_runner_aure_stage}")
        return len(cdr_aure_ast_sa_issues) == 0, cdr_aure_ast_sa_issues


class CodeRunnerAuditRecorderAstSandboxProcessor:
    """Cryptographic Audit Recorder processor for AstSandbox within Code Runner (CDR)."""

    CDR_AST_SANDBOX_LIMIT = 107
    CDR_AST_SANDBOX_FACTOR = 1.37

    def __init__(self):
        self._cdr_aure_ast_sa_registry: Dict[str, CodeRunnerAuditRecorderAstSandboxRecord] = {}
        self._cdr_aure_ast_sa_audit: List[str] = []

    def upsert_ast_sandbox_aure(self, rec_id: str, value: float, stage: str = "PARSED") -> CodeRunnerAuditRecorderAstSandboxRecord:
        """Create or update AstSandbox record with cpu_millis in audit_recorder."""
        cdr_aure_ast_sa_rec = CodeRunnerAuditRecorderAstSandboxRecord(
            ast_sandbox_id=rec_id,
            code_runner_aure_stage=stage,
            cpu_millis_aure=float(value),
        )
        self._cdr_aure_ast_sa_registry[rec_id] = cdr_aure_ast_sa_rec
        self._cdr_aure_ast_sa_audit.append(f"CDR:aure:AstSandbox:{rec_id}={value:.2f}")
        return cdr_aure_ast_sa_rec

    def audit_ast_sandbox_drift(self, cdr_aure_ast_sa_obs: List[float]) -> Dict[str, Any]:
        """Evaluate AstSandbox threshold drift and integrity digest."""
        cdr_aure_ast_sa_breaches = [x for x in cdr_aure_ast_sa_obs if x < 8.0 or x > 107.0]
        cdr_aure_ast_sa_digest_src = f"CDR:aure:AstSandbox:{len(cdr_aure_ast_sa_obs)}:{len(cdr_aure_ast_sa_breaches)}"
        cdr_aure_ast_sa_digest = hashlib.sha256(cdr_aure_ast_sa_digest_src.encode("utf-8")).hexdigest()[:16]
        cdr_aure_ast_sa_ratio = round(len(cdr_aure_ast_sa_breaches) / float(len(cdr_aure_ast_sa_obs)), 4) if cdr_aure_ast_sa_obs else 0.0
        return {
            "entity": "AstSandbox",
            "total": len(cdr_aure_ast_sa_obs),
            "breaches": len(cdr_aure_ast_sa_breaches),
            "breach_ratio": cdr_aure_ast_sa_ratio,
            "digest": cdr_aure_ast_sa_digest,
        }

    def filter_ast_sandbox_above_aure(self, min_cpu_millis: float = 8.0) -> List[CodeRunnerAuditRecorderAstSandboxRecord]:
        """Return AstSandbox records in audit_recorder where cpu_millis_aure >= threshold."""
        return [r for r in self._cdr_aure_ast_sa_registry.values() if r.cpu_millis_aure >= min_cpu_millis]

    def export_ast_sandbox_snapshot_aure(self) -> str:
        """Serialize AstSandbox audit_recorder registry state as JSON snapshot."""
        cdr_aure_ast_sa_rows = [
            {
                "id": r.ast_sandbox_id,
                "stage": r.code_runner_aure_stage,
                "cpu_millis": r.cpu_millis_aure,
                "score": r.compute_ast_sandbox_score_aure(),
            }
            for r in self._cdr_aure_ast_sa_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "audit_recorder", "entity": "AstSandbox", "rows": cdr_aure_ast_sa_rows}, indent=2)

@dataclass
class CodeRunnerAuditRecorderMemoryLimitRecord:
    """Cryptographic Audit Recorder record for MemoryLimit in Code Runner (CDR)."""
    memory_limit_id: str
    code_runner_aure_stage: str = "SANDBOXED"
    peak_kb_aure: float = 21.9
    cdr_aure_memory_tags: List[str] = field(default_factory=lambda: ["CDR", "aure", "memory_limit"])
    cdr_aure_memory_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_memory_limit_score_aure(self, weight: float = 1.54) -> float:
        """Evaluate aure weighted peak_kb score for MemoryLimit."""
        cdr_aure_memory_raw = (self.peak_kb_aure * weight) + 2.9
        cdr_aure_memory_clamped = max(19.0, min(136.0, cdr_aure_memory_raw))
        return round(cdr_aure_memory_clamped, 4)

    def validate_memory_limit_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify MemoryLimit audit_recorder invariants and peak_kb bounds [19.0, 136.0]."""
        cdr_aure_memory_issues: List[str] = []
        if not self.memory_limit_id:
            cdr_aure_memory_issues.append("CDR-aure-02: missing memory_limit_id")
        if self.peak_kb_aure < 19.0 or self.peak_kb_aure > 136.0:
            cdr_aure_memory_issues.append(f"CDR-aure-02: peak_kb={self.peak_kb_aure} outside [19.0, 136.0]")
        if self.code_runner_aure_stage not in CDR_AUDIT_RECORDER_STATES:
            cdr_aure_memory_issues.append(f"CDR-aure-02: invalid stage {self.code_runner_aure_stage}")
        return len(cdr_aure_memory_issues) == 0, cdr_aure_memory_issues


class CodeRunnerAuditRecorderMemoryLimitProcessor:
    """Cryptographic Audit Recorder processor for MemoryLimit within Code Runner (CDR)."""

    CDR_MEMORY_LIMIT_LIMIT = 136
    CDR_MEMORY_LIMIT_FACTOR = 1.54

    def __init__(self):
        self._cdr_aure_memory_registry: Dict[str, CodeRunnerAuditRecorderMemoryLimitRecord] = {}
        self._cdr_aure_memory_audit: List[str] = []

    def upsert_memory_limit_aure(self, rec_id: str, value: float, stage: str = "SANDBOXED") -> CodeRunnerAuditRecorderMemoryLimitRecord:
        """Create or update MemoryLimit record with peak_kb in audit_recorder."""
        cdr_aure_memory_rec = CodeRunnerAuditRecorderMemoryLimitRecord(
            memory_limit_id=rec_id,
            code_runner_aure_stage=stage,
            peak_kb_aure=float(value),
        )
        self._cdr_aure_memory_registry[rec_id] = cdr_aure_memory_rec
        self._cdr_aure_memory_audit.append(f"CDR:aure:MemoryLimit:{rec_id}={value:.2f}")
        return cdr_aure_memory_rec

    def entropy_memory_limit_buckets(self, cdr_aure_memory_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for MemoryLimit."""
        if not cdr_aure_memory_points:
            return {"entity": "MemoryLimit", "mode": "entropy_aure", "entropy": 0.0, "bins": bins}
        cdr_aure_memory_lo, cdr_aure_memory_hi = min(cdr_aure_memory_points), max(cdr_aure_memory_points)
        cdr_aure_memory_span = (cdr_aure_memory_hi - cdr_aure_memory_lo) or 1.0
        cdr_aure_memory_hist = [0] * bins
        for cdr_aure_memory_p in cdr_aure_memory_points:
            cdr_aure_memory_bi = min(bins - 1, int(((cdr_aure_memory_p - cdr_aure_memory_lo) / cdr_aure_memory_span) * bins))
            cdr_aure_memory_hist[cdr_aure_memory_bi] += 1
        cdr_aure_memory_tot = float(len(cdr_aure_memory_points))
        cdr_aure_memory_ent = -sum((c / cdr_aure_memory_tot) * math.log2(c / cdr_aure_memory_tot) for c in cdr_aure_memory_hist if c > 0)
        return {
            "entity": "MemoryLimit",
            "bins": cdr_aure_memory_hist,
            "entropy": round(cdr_aure_memory_ent, 4),
        }

    def filter_memory_limit_above_aure(self, min_peak_kb: float = 22.5) -> List[CodeRunnerAuditRecorderMemoryLimitRecord]:
        """Return MemoryLimit records in audit_recorder where peak_kb_aure >= threshold."""
        return [r for r in self._cdr_aure_memory_registry.values() if r.peak_kb_aure >= min_peak_kb]

    def export_memory_limit_snapshot_aure(self) -> str:
        """Serialize MemoryLimit audit_recorder registry state as JSON snapshot."""
        cdr_aure_memory_rows = [
            {
                "id": r.memory_limit_id,
                "stage": r.code_runner_aure_stage,
                "peak_kb": r.peak_kb_aure,
                "score": r.compute_memory_limit_score_aure(),
            }
            for r in self._cdr_aure_memory_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "audit_recorder", "entity": "MemoryLimit", "rows": cdr_aure_memory_rows}, indent=2)

@dataclass
class CodeRunnerAuditRecorderTestHarnessRecord:
    """Cryptographic Audit Recorder record for TestHarness in Code Runner (CDR)."""
    test_harness_id: str
    code_runner_aure_stage: str = "EXECUTED"
    pass_ratio_aure: float = 5.1
    cdr_aure_test_h_tags: List[str] = field(default_factory=lambda: ["CDR", "aure", "test_harness"])
    cdr_aure_test_h_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_test_harness_score_aure(self, weight: float = 1.71) -> float:
        """Evaluate aure weighted pass_ratio score for TestHarness."""
        cdr_aure_test_h_raw = (self.pass_ratio_aure * weight) + 0.1
        cdr_aure_test_h_clamped = max(5.0, min(165.0, cdr_aure_test_h_raw))
        return round(cdr_aure_test_h_clamped, 4)

    def validate_test_harness_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify TestHarness audit_recorder invariants and pass_ratio bounds [5.0, 165.0]."""
        cdr_aure_test_h_issues: List[str] = []
        if not self.test_harness_id:
            cdr_aure_test_h_issues.append("CDR-aure-03: missing test_harness_id")
        if self.pass_ratio_aure < 5.0 or self.pass_ratio_aure > 165.0:
            cdr_aure_test_h_issues.append(f"CDR-aure-03: pass_ratio={self.pass_ratio_aure} outside [5.0, 165.0]")
        if self.code_runner_aure_stage not in CDR_AUDIT_RECORDER_STATES:
            cdr_aure_test_h_issues.append(f"CDR-aure-03: invalid stage {self.code_runner_aure_stage}")
        return len(cdr_aure_test_h_issues) == 0, cdr_aure_test_h_issues


class CodeRunnerAuditRecorderTestHarnessProcessor:
    """Cryptographic Audit Recorder processor for TestHarness within Code Runner (CDR)."""

    CDR_TEST_HARNESS_LIMIT = 165
    CDR_TEST_HARNESS_FACTOR = 1.71

    def __init__(self):
        self._cdr_aure_test_h_registry: Dict[str, CodeRunnerAuditRecorderTestHarnessRecord] = {}
        self._cdr_aure_test_h_audit: List[str] = []

    def upsert_test_harness_aure(self, rec_id: str, value: float, stage: str = "EXECUTED") -> CodeRunnerAuditRecorderTestHarnessRecord:
        """Create or update TestHarness record with pass_ratio in audit_recorder."""
        cdr_aure_test_h_rec = CodeRunnerAuditRecorderTestHarnessRecord(
            test_harness_id=rec_id,
            code_runner_aure_stage=stage,
            pass_ratio_aure=float(value),
        )
        self._cdr_aure_test_h_registry[rec_id] = cdr_aure_test_h_rec
        self._cdr_aure_test_h_audit.append(f"CDR:aure:TestHarness:{rec_id}={value:.2f}")
        return cdr_aure_test_h_rec

    def evaluate_test_harness_cohort(self, cdr_aure_test_h_samples: List[float]) -> Dict[str, Any]:
        """Compute TestHarness cohort dispersion and z-score outlier count."""
        if not cdr_aure_test_h_samples:
            return {"entity": "TestHarness", "mode": "zscore_aure", "count": 0, "mean": 0.0, "outliers": 0}
        cdr_aure_test_h_scaled = [round((v * self.CDR_TEST_HARNESS_FACTOR) + 0.1, 4) for v in cdr_aure_test_h_samples]
        cdr_aure_test_h_n = len(cdr_aure_test_h_scaled)
        cdr_aure_test_h_mean = sum(cdr_aure_test_h_scaled) / float(cdr_aure_test_h_n)
        cdr_aure_test_h_var = sum((x - cdr_aure_test_h_mean) ** 2 for x in cdr_aure_test_h_scaled) / float(cdr_aure_test_h_n)
        cdr_aure_test_h_std = math.sqrt(cdr_aure_test_h_var) or 1e-6
        cdr_aure_test_h_outliers = sum(1 for x in cdr_aure_test_h_scaled if abs(x - cdr_aure_test_h_mean) > 2.0 * cdr_aure_test_h_std)
        return {
            "entity": "TestHarness",
            "metric": "pass_ratio",
            "count": cdr_aure_test_h_n,
            "mean": round(cdr_aure_test_h_mean, 4),
            "std_dev": round(cdr_aure_test_h_std, 4),
            "outliers": cdr_aure_test_h_outliers,
        }

    def filter_test_harness_above_aure(self, min_pass_ratio: float = 12.0) -> List[CodeRunnerAuditRecorderTestHarnessRecord]:
        """Return TestHarness records in audit_recorder where pass_ratio_aure >= threshold."""
        return [r for r in self._cdr_aure_test_h_registry.values() if r.pass_ratio_aure >= min_pass_ratio]

    def export_test_harness_snapshot_aure(self) -> str:
        """Serialize TestHarness audit_recorder registry state as JSON snapshot."""
        cdr_aure_test_h_rows = [
            {
                "id": r.test_harness_id,
                "stage": r.code_runner_aure_stage,
                "pass_ratio": r.pass_ratio_aure,
                "score": r.compute_test_harness_score_aure(),
            }
            for r in self._cdr_aure_test_h_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "audit_recorder", "entity": "TestHarness", "rows": cdr_aure_test_h_rows}, indent=2)

@dataclass
class CodeRunnerAuditRecorderStdoutCaptureRecord:
    """Cryptographic Audit Recorder record for StdoutCapture in Code Runner (CDR)."""
    stdout_capture_id: str
    code_runner_aure_stage: str = "GRADED"
    ast_nodes_aure: float = 18.0
    cdr_aure_stdout_tags: List[str] = field(default_factory=lambda: ["CDR", "aure", "stdout_capture"])
    cdr_aure_stdout_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_stdout_capture_score_aure(self, weight: float = 1.03) -> float:
        """Evaluate aure weighted ast_nodes score for StdoutCapture."""
        cdr_aure_stdout_raw = (self.ast_nodes_aure * weight) + 2.0
        cdr_aure_stdout_clamped = max(16.0, min(194.0, cdr_aure_stdout_raw))
        return round(cdr_aure_stdout_clamped, 4)

    def validate_stdout_capture_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify StdoutCapture audit_recorder invariants and ast_nodes bounds [16.0, 194.0]."""
        cdr_aure_stdout_issues: List[str] = []
        if not self.stdout_capture_id:
            cdr_aure_stdout_issues.append("CDR-aure-04: missing stdout_capture_id")
        if self.ast_nodes_aure < 16.0 or self.ast_nodes_aure > 194.0:
            cdr_aure_stdout_issues.append(f"CDR-aure-04: ast_nodes={self.ast_nodes_aure} outside [16.0, 194.0]")
        if self.code_runner_aure_stage not in CDR_AUDIT_RECORDER_STATES:
            cdr_aure_stdout_issues.append(f"CDR-aure-04: invalid stage {self.code_runner_aure_stage}")
        return len(cdr_aure_stdout_issues) == 0, cdr_aure_stdout_issues


class CodeRunnerAuditRecorderStdoutCaptureProcessor:
    """Cryptographic Audit Recorder processor for StdoutCapture within Code Runner (CDR)."""

    CDR_STDOUT_CAPTURE_LIMIT = 194
    CDR_STDOUT_CAPTURE_FACTOR = 1.03

    def __init__(self):
        self._cdr_aure_stdout_registry: Dict[str, CodeRunnerAuditRecorderStdoutCaptureRecord] = {}
        self._cdr_aure_stdout_audit: List[str] = []

    def upsert_stdout_capture_aure(self, rec_id: str, value: float, stage: str = "GRADED") -> CodeRunnerAuditRecorderStdoutCaptureRecord:
        """Create or update StdoutCapture record with ast_nodes in audit_recorder."""
        cdr_aure_stdout_rec = CodeRunnerAuditRecorderStdoutCaptureRecord(
            stdout_capture_id=rec_id,
            code_runner_aure_stage=stage,
            ast_nodes_aure=float(value),
        )
        self._cdr_aure_stdout_registry[rec_id] = cdr_aure_stdout_rec
        self._cdr_aure_stdout_audit.append(f"CDR:aure:StdoutCapture:{rec_id}={value:.2f}")
        return cdr_aure_stdout_rec

    def smooth_stdout_capture_series(self, cdr_aure_stdout_series: List[float], alpha: float = 0.45) -> Dict[str, Any]:
        """Apply exponential smoothing over StdoutCapture ast_nodes time series."""
        if not cdr_aure_stdout_series:
            return {"entity": "StdoutCapture", "mode": "ema_aure", "ema": 0.0, "slope": 0.0}
        cdr_aure_stdout_ema = cdr_aure_stdout_series[0] * self.CDR_STDOUT_CAPTURE_FACTOR
        cdr_aure_stdout_prev = cdr_aure_stdout_ema
        for cdr_aure_stdout_pt in cdr_aure_stdout_series[1:]:
            cdr_aure_stdout_prev = cdr_aure_stdout_ema
            cdr_aure_stdout_adj = (cdr_aure_stdout_pt * self.CDR_STDOUT_CAPTURE_FACTOR) + 2.0
            cdr_aure_stdout_ema = (alpha * cdr_aure_stdout_adj) + ((1.0 - alpha) * cdr_aure_stdout_ema)
        return {
            "entity": "StdoutCapture",
            "metric": "ast_nodes",
            "ema": round(cdr_aure_stdout_ema, 4),
            "slope": round(cdr_aure_stdout_ema - cdr_aure_stdout_prev, 4),
        }

    def filter_stdout_capture_above_aure(self, min_ast_nodes: float = 26.5) -> List[CodeRunnerAuditRecorderStdoutCaptureRecord]:
        """Return StdoutCapture records in audit_recorder where ast_nodes_aure >= threshold."""
        return [r for r in self._cdr_aure_stdout_registry.values() if r.ast_nodes_aure >= min_ast_nodes]

    def export_stdout_capture_snapshot_aure(self) -> str:
        """Serialize StdoutCapture audit_recorder registry state as JSON snapshot."""
        cdr_aure_stdout_rows = [
            {
                "id": r.stdout_capture_id,
                "stage": r.code_runner_aure_stage,
                "ast_nodes": r.ast_nodes_aure,
                "score": r.compute_stdout_capture_score_aure(),
            }
            for r in self._cdr_aure_stdout_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "audit_recorder", "entity": "StdoutCapture", "rows": cdr_aure_stdout_rows}, indent=2)

@dataclass
class CodeRunnerAuditRecorderRuntimeQuotaRecord:
    """Cryptographic Audit Recorder record for RuntimeQuota in Code Runner (CDR)."""
    runtime_quota_id: str
    code_runner_aure_stage: str = "PARSED"
    cpu_millis_aure: float = 5.9
    cdr_aure_runtim_tags: List[str] = field(default_factory=lambda: ["CDR", "aure", "runtime_quota"])
    cdr_aure_runtim_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_runtime_quota_score_aure(self, weight: float = 1.2) -> float:
        """Evaluate aure weighted cpu_millis score for RuntimeQuota."""
        cdr_aure_runtim_raw = (self.cpu_millis_aure * weight) + 3.9
        cdr_aure_runtim_clamped = max(2.0, min(73.0, cdr_aure_runtim_raw))
        return round(cdr_aure_runtim_clamped, 4)

    def validate_runtime_quota_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify RuntimeQuota audit_recorder invariants and cpu_millis bounds [2.0, 73.0]."""
        cdr_aure_runtim_issues: List[str] = []
        if not self.runtime_quota_id:
            cdr_aure_runtim_issues.append("CDR-aure-05: missing runtime_quota_id")
        if self.cpu_millis_aure < 2.0 or self.cpu_millis_aure > 73.0:
            cdr_aure_runtim_issues.append(f"CDR-aure-05: cpu_millis={self.cpu_millis_aure} outside [2.0, 73.0]")
        if self.code_runner_aure_stage not in CDR_AUDIT_RECORDER_STATES:
            cdr_aure_runtim_issues.append(f"CDR-aure-05: invalid stage {self.code_runner_aure_stage}")
        return len(cdr_aure_runtim_issues) == 0, cdr_aure_runtim_issues


class CodeRunnerAuditRecorderRuntimeQuotaProcessor:
    """Cryptographic Audit Recorder processor for RuntimeQuota within Code Runner (CDR)."""

    CDR_RUNTIME_QUOTA_LIMIT = 73
    CDR_RUNTIME_QUOTA_FACTOR = 1.2

    def __init__(self):
        self._cdr_aure_runtim_registry: Dict[str, CodeRunnerAuditRecorderRuntimeQuotaRecord] = {}
        self._cdr_aure_runtim_audit: List[str] = []

    def upsert_runtime_quota_aure(self, rec_id: str, value: float, stage: str = "PARSED") -> CodeRunnerAuditRecorderRuntimeQuotaRecord:
        """Create or update RuntimeQuota record with cpu_millis in audit_recorder."""
        cdr_aure_runtim_rec = CodeRunnerAuditRecorderRuntimeQuotaRecord(
            runtime_quota_id=rec_id,
            code_runner_aure_stage=stage,
            cpu_millis_aure=float(value),
        )
        self._cdr_aure_runtim_registry[rec_id] = cdr_aure_runtim_rec
        self._cdr_aure_runtim_audit.append(f"CDR:aure:RuntimeQuota:{rec_id}={value:.2f}")
        return cdr_aure_runtim_rec

    def quantiles_runtime_quota_band(self, cdr_aure_runtim_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for RuntimeQuota cpu_millis."""
        if not cdr_aure_runtim_values:
            return {"entity": "RuntimeQuota", "mode": "quantile_aure", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cdr_aure_runtim_sorted = sorted(round(v * self.CDR_RUNTIME_QUOTA_FACTOR + 3.9, 4) for v in cdr_aure_runtim_values)
        cdr_aure_runtim_k = len(cdr_aure_runtim_sorted) - 1
        cdr_aure_runtim_p25 = cdr_aure_runtim_sorted[int(0.25 * cdr_aure_runtim_k)]
        cdr_aure_runtim_p50 = cdr_aure_runtim_sorted[int(0.50 * cdr_aure_runtim_k)]
        cdr_aure_runtim_p90 = cdr_aure_runtim_sorted[int(0.90 * cdr_aure_runtim_k)]
        return {
            "entity": "RuntimeQuota",
            "metric": "cpu_millis",
            "p25": cdr_aure_runtim_p25,
            "p50": cdr_aure_runtim_p50,
            "p90": cdr_aure_runtim_p90,
        }

    def filter_runtime_quota_above_aure(self, min_cpu_millis: float = 16.0) -> List[CodeRunnerAuditRecorderRuntimeQuotaRecord]:
        """Return RuntimeQuota records in audit_recorder where cpu_millis_aure >= threshold."""
        return [r for r in self._cdr_aure_runtim_registry.values() if r.cpu_millis_aure >= min_cpu_millis]

    def export_runtime_quota_snapshot_aure(self) -> str:
        """Serialize RuntimeQuota audit_recorder registry state as JSON snapshot."""
        cdr_aure_runtim_rows = [
            {
                "id": r.runtime_quota_id,
                "stage": r.code_runner_aure_stage,
                "cpu_millis": r.cpu_millis_aure,
                "score": r.compute_runtime_quota_score_aure(),
            }
            for r in self._cdr_aure_runtim_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "audit_recorder", "entity": "RuntimeQuota", "rows": cdr_aure_runtim_rows}, indent=2)

@dataclass
class CodeRunnerAuditRecorderExitTraceRecord:
    """Cryptographic Audit Recorder record for ExitTrace in Code Runner (CDR)."""
    exit_trace_id: str
    code_runner_aure_stage: str = "SANDBOXED"
    peak_kb_aure: float = 14.1
    cdr_aure_exit_t_tags: List[str] = field(default_factory=lambda: ["CDR", "aure", "exit_trace"])
    cdr_aure_exit_t_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exit_trace_score_aure(self, weight: float = 1.37) -> float:
        """Evaluate aure weighted peak_kb score for ExitTrace."""
        cdr_aure_exit_t_raw = (self.peak_kb_aure * weight) + 1.1
        cdr_aure_exit_t_clamped = max(13.0, min(102.0, cdr_aure_exit_t_raw))
        return round(cdr_aure_exit_t_clamped, 4)

    def validate_exit_trace_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify ExitTrace audit_recorder invariants and peak_kb bounds [13.0, 102.0]."""
        cdr_aure_exit_t_issues: List[str] = []
        if not self.exit_trace_id:
            cdr_aure_exit_t_issues.append("CDR-aure-06: missing exit_trace_id")
        if self.peak_kb_aure < 13.0 or self.peak_kb_aure > 102.0:
            cdr_aure_exit_t_issues.append(f"CDR-aure-06: peak_kb={self.peak_kb_aure} outside [13.0, 102.0]")
        if self.code_runner_aure_stage not in CDR_AUDIT_RECORDER_STATES:
            cdr_aure_exit_t_issues.append(f"CDR-aure-06: invalid stage {self.code_runner_aure_stage}")
        return len(cdr_aure_exit_t_issues) == 0, cdr_aure_exit_t_issues


class CodeRunnerAuditRecorderExitTraceProcessor:
    """Cryptographic Audit Recorder processor for ExitTrace within Code Runner (CDR)."""

    CDR_EXIT_TRACE_LIMIT = 102
    CDR_EXIT_TRACE_FACTOR = 1.37

    def __init__(self):
        self._cdr_aure_exit_t_registry: Dict[str, CodeRunnerAuditRecorderExitTraceRecord] = {}
        self._cdr_aure_exit_t_audit: List[str] = []

    def upsert_exit_trace_aure(self, rec_id: str, value: float, stage: str = "SANDBOXED") -> CodeRunnerAuditRecorderExitTraceRecord:
        """Create or update ExitTrace record with peak_kb in audit_recorder."""
        cdr_aure_exit_t_rec = CodeRunnerAuditRecorderExitTraceRecord(
            exit_trace_id=rec_id,
            code_runner_aure_stage=stage,
            peak_kb_aure=float(value),
        )
        self._cdr_aure_exit_t_registry[rec_id] = cdr_aure_exit_t_rec
        self._cdr_aure_exit_t_audit.append(f"CDR:aure:ExitTrace:{rec_id}={value:.2f}")
        return cdr_aure_exit_t_rec

    def audit_exit_trace_drift(self, cdr_aure_exit_t_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ExitTrace threshold drift and integrity digest."""
        cdr_aure_exit_t_breaches = [x for x in cdr_aure_exit_t_obs if x < 13.0 or x > 102.0]
        cdr_aure_exit_t_digest_src = f"CDR:aure:ExitTrace:{len(cdr_aure_exit_t_obs)}:{len(cdr_aure_exit_t_breaches)}"
        cdr_aure_exit_t_digest = hashlib.sha256(cdr_aure_exit_t_digest_src.encode("utf-8")).hexdigest()[:16]
        cdr_aure_exit_t_ratio = round(len(cdr_aure_exit_t_breaches) / float(len(cdr_aure_exit_t_obs)), 4) if cdr_aure_exit_t_obs else 0.0
        return {
            "entity": "ExitTrace",
            "total": len(cdr_aure_exit_t_obs),
            "breaches": len(cdr_aure_exit_t_breaches),
            "breach_ratio": cdr_aure_exit_t_ratio,
            "digest": cdr_aure_exit_t_digest,
        }

    def filter_exit_trace_above_aure(self, min_peak_kb: float = 30.5) -> List[CodeRunnerAuditRecorderExitTraceRecord]:
        """Return ExitTrace records in audit_recorder where peak_kb_aure >= threshold."""
        return [r for r in self._cdr_aure_exit_t_registry.values() if r.peak_kb_aure >= min_peak_kb]

    def export_exit_trace_snapshot_aure(self) -> str:
        """Serialize ExitTrace audit_recorder registry state as JSON snapshot."""
        cdr_aure_exit_t_rows = [
            {
                "id": r.exit_trace_id,
                "stage": r.code_runner_aure_stage,
                "peak_kb": r.peak_kb_aure,
                "score": r.compute_exit_trace_score_aure(),
            }
            for r in self._cdr_aure_exit_t_registry.values()
        ]
        return json.dumps({"domain": "code_runner", "module": "audit_recorder", "entity": "ExitTrace", "rows": cdr_aure_exit_t_rows}, indent=2)
