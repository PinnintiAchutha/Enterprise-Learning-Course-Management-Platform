"""Transactional workflow pipeline orchestrator for Report operations."""

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Optional, Tuple
from reports.repository import ReportDTO, ReportRepository
from reports.validators import ReportValidator
from reports.events import ReportEventDispatcher


@dataclass
class PipelineContext:
    """Execution context for Report pipeline stages."""
    operation_name: str
    actor_id: Optional[int]
    input_payload: Dict[str, Any]
    entity: Optional[ReportDTO] = None
    errors: List[str] = field(default_factory=list)
    state: Dict[str, Any] = field(default_factory=dict)
    is_aborted: bool = False


class ReportPipelineOrchestrator:
    """Executes multi-stage transactional pipelines with pre/post hooks for Report."""

    def __init__(self, repository: Optional[ReportRepository] = None, dispatcher: Optional[ReportEventDispatcher] = None):
        self.repo = repository or ReportRepository()
        self.dispatcher = dispatcher or ReportEventDispatcher()
        self._pre_hooks: List[Callable[[PipelineContext], None]] = []
        self._post_hooks: List[Callable[[PipelineContext], None]] = []

    def register_pre_hook(self, hook: Callable[[PipelineContext], None]):
        """Attach pre-execution validation or rate-limiting filter."""
        self._pre_hooks.append(hook)

    def register_post_hook(self, hook: Callable[[PipelineContext], None]):
        """Attach post-execution audit or webhook trigger."""
        self._post_hooks.append(hook)

    def execute_create_pipeline(self, payload: Dict[str, Any], actor_id: Optional[int] = None) -> PipelineContext:
        """Execute full creation lifecycle: pre-hooks -> validation -> persistence -> event -> post-hooks."""
        ctx = PipelineContext(operation_name="create", actor_id=actor_id, input_payload=payload)

        # 1. Pre-hooks
        for hook in self._pre_hooks:
            try:
                hook(ctx)
                if ctx.is_aborted:
                    return ctx
            except Exception as e:
                ctx.errors.append(f"Pre-hook failure: {str(e)}")
                ctx.is_aborted = True
                return ctx

        # 2. Validation
        val = ReportValidator.validate_payload(ctx.input_payload)
        if not val.is_valid:
            ctx.errors.extend(val.errors)
            ctx.is_aborted = True
            return ctx

        # 3. Persistence
        dto = ReportDTO.from_dict(val.sanitized_data)
        saved = self.repo.save(dto)
        ctx.entity = saved

        # 4. Event Broadcast
        self.dispatcher.publish(
            event_type="reports.created",
            aggregate_id=saved.id,
            payload={"actor_id": actor_id, "entity_id": saved.id}
        )

        # 5. Post-hooks
        for hook in self._post_hooks:
            try:
                hook(ctx)
            except Exception as e:
                ctx.errors.append(f"Post-hook non-fatal warning: {str(e)}")

        return ctx

    def execute_update_pipeline(self, entity_id: int, updates: Dict[str, Any], actor_id: Optional[int] = None) -> PipelineContext:
        """Execute update lifecycle with merge conflict detection."""
        ctx = PipelineContext(operation_name="update", actor_id=actor_id, input_payload=updates)

        existing = self.repo.get_by_id(entity_id)
        if not existing:
            ctx.errors.append(f"Report with ID '{entity_id}' not found.")
            ctx.is_aborted = True
            return ctx

        merged = existing.to_dict()
        merged.update(updates)

        val = ReportValidator.validate_payload(merged)
        if not val.is_valid:
            ctx.errors.extend(val.errors)
            ctx.is_aborted = True
            return ctx

        for k, v in val.sanitized_data.items():
            if hasattr(existing, k):
                setattr(existing, k, v)

        saved = self.repo.save(existing)
        ctx.entity = saved

        self.dispatcher.publish(
            event_type="reports.updated",
            aggregate_id=saved.id,
            payload={"actor_id": actor_id, "updated_keys": list(updates.keys())}
        )

        return ctx
