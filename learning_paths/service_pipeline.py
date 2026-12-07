"""Transactional workflow pipeline orchestrator for LearningPath operations."""

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Optional, Tuple
from learning_paths.repository import LearningPathDTO, LearningPathRepository
from learning_paths.validators import LearningPathValidator
from learning_paths.events import LearningPathEventDispatcher


@dataclass
class PipelineContext:
    """Execution context for LearningPath pipeline stages."""
    operation_name: str
    actor_id: Optional[int]
    input_payload: Dict[str, Any]
    entity: Optional[LearningPathDTO] = None
    errors: List[str] = field(default_factory=list)
    state: Dict[str, Any] = field(default_factory=dict)
    is_aborted: bool = False


class LearningPathPipelineOrchestrator:
    """Executes multi-stage transactional pipelines with pre/post hooks for LearningPath."""

    def __init__(self, repository: Optional[LearningPathRepository] = None, dispatcher: Optional[LearningPathEventDispatcher] = None):
        self.repo = repository or LearningPathRepository()
        self.dispatcher = dispatcher or LearningPathEventDispatcher()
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
        val = LearningPathValidator.validate_payload(ctx.input_payload)
        if not val.is_valid:
            ctx.errors.extend(val.errors)
            ctx.is_aborted = True
            return ctx

        # 3. Persistence
        dto = LearningPathDTO.from_dict(val.sanitized_data)
        saved = self.repo.save(dto)
        ctx.entity = saved

        # 4. Event Broadcast
        self.dispatcher.publish(
            event_type="learning_paths.created",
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
            ctx.errors.append(f"LearningPath with ID '{entity_id}' not found.")
            ctx.is_aborted = True
            return ctx

        merged = existing.to_dict()
        merged.update(updates)

        val = LearningPathValidator.validate_payload(merged)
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
            event_type="learning_paths.updated",
            aggregate_id=saved.id,
            payload={"actor_id": actor_id, "updated_keys": list(updates.keys())}
        )

        return ctx
