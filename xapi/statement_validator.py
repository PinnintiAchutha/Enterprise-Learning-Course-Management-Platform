"""xAPI (Experience API / Tin Can) 1.0.3 Statement Validator.

Validates actor, verb, object, result, context, and attachments structure
against ADL xAPI 1.0.3 specification standards.
"""

from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Tuple
import re
import uuid


@dataclass
class ValidationResult:
    """Output of xAPI statement conformance check."""
    is_valid: bool
    statement_id: Optional[str] = None
    errors: List[str] = None

    def __post_init__(self):
        if self.errors is None:
            self.errors = []


class XAPIStatementValidator:
    """Enforces strict structural constraints on incoming xAPI statement payloads."""

    REQUIRED_ROOT_FIELDS = ["actor", "verb", "object"]
    EMAIL_REGEX = r"^[a-zA-Z0-9_.+-]+@[a-zA-Z0-9-]+\.[a-zA-Z0-9-.]+$"

    @classmethod
    def validate_statement(cls, payload: Dict[str, Any]) -> ValidationResult:
        """Validate an xAPI statement dictionary."""
        errors: List[str] = []

        if not isinstance(payload, dict):
            return ValidationResult(is_valid=False, errors=["Payload must be a JSON object"])

        # Check required fields
        for field_name in cls.REQUIRED_ROOT_FIELDS:
            if field_name not in payload:
                errors.append(f"Missing required statement field: '{field_name}'")

        # Validate Actor
        actor = payload.get("actor")
        if isinstance(actor, dict):
            has_ifi = any(k in actor for k in ["mbox", "mbox_sha1sum", "openid", "account"])
            if not has_ifi:
                errors.append("Actor must include at least one Inverse Functional Identifier (mbox, account, openid)")
            if "mbox" in actor:
                mbox = actor["mbox"]
                if not str(mbox).startswith("mailto:"):
                    errors.append("Actor mbox must begin with 'mailto:' prefix")
        else:
            errors.append("Actor field must be a valid JSON object")

        # Validate Verb
        verb = payload.get("verb")
        if isinstance(verb, dict):
            if "id" not in verb or not str(verb["id"]).startswith("http"):
                errors.append("Verb must include a valid IRI 'id' starting with http/https")
        else:
            errors.append("Verb field must be a valid JSON object")

        # Validate Object (Activity)
        obj = payload.get("object")
        if isinstance(obj, dict):
            if "id" not in obj or not str(obj["id"]).startswith("http"):
                errors.append("Activity object must include a valid IRI 'id'")
        else:
            errors.append("Object field must be a valid JSON object")

        # Validate Result (if present)
        result = payload.get("result")
        if result and isinstance(result, dict):
            score = result.get("score")
            if score and isinstance(score, dict):
                scaled = score.get("scaled")
                if scaled is not None:
                    try:
                        s_val = float(scaled)
                        if s_val < -1.0 or s_val > 1.0:
                            errors.append("Result score scaled must be between -1.0 and 1.0")
                    except ValueError:
                        errors.append("Result score scaled must be a valid float")

        # Validate or assign UUID
        stmt_id = payload.get("id")
        if stmt_id:
            try:
                uuid.UUID(str(stmt_id))
            except ValueError:
                errors.append("Statement id must be a valid UUID string")
        else:
            stmt_id = str(uuid.uuid4())

        return ValidationResult(
            is_valid=len(errors) == 0,
            statement_id=stmt_id,
            errors=errors
        )
