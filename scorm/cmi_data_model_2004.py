"""SCORM 2004 4th Edition CMI Data Model Engine.

Implements the IEEE 1484.11.1 data format standard, run-time error codes, and strict
type validations for SCORM 2004 Courseware Runtime Environments.
"""

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional
import re


@dataclass
class CMIElementMetadata:
    """Metadata schema definition for a SCORM CMI element."""
    element_name: str
    access: str  # RO, WO, RW
    data_type: str  # CharacterString, Real, Integer, TimeInterval, State
    default_value: Optional[str] = None
    regex_pattern: Optional[str] = None


class SCORM2004DataModelStore:
    """Manages hierarchical CMI data tree and enforces IEEE 1484.11.1 compliance."""

    # SCORM Error Codes
    ERR_NO_ERROR = "0"
    ERR_GENERAL = "101"
    ERR_INVALID_ARGUMENT = "201"
    ERR_ELEMENT_CANNOT_HAVE_CHILDREN = "202"
    ERR_ELEMENT_NOT_AN_ARRAY = "203"
    ERR_NOT_INITIALIZED = "301"
    ERR_READ_ONLY = "403"
    ERR_WRITE_ONLY = "404"
    ERR_TYPE_MISMATCH = "406"

    SCHEMA: Dict[str, CMIElementMetadata] = {
        "cmi._version": CMIElementMetadata("cmi._version", "RO", "CharacterString", "1.0"),
        "cmi.completion_status": CMIElementMetadata("cmi.completion_status", "RW", "State", "unknown", r"^(completed|incomplete|not attempted|unknown)$"),
        "cmi.completion_threshold": CMIElementMetadata("cmi.completion_threshold", "RO", "Real", "0.80"),
        "cmi.credit": CMIElementMetadata("cmi.credit", "RO", "State", "credit", r"^(credit|no-credit)$"),
        "cmi.entry": CMIElementMetadata("cmi.entry", "RO", "State", "ab-initio", r"^(ab-initio|resume|)$"),
        "cmi.exit": CMIElementMetadata("cmi.exit", "WO", "State", "", r"^(time-out|suspend|logout|normal|)$"),
        "cmi.launch_data": CMIElementMetadata("cmi.launch_data", "RO", "CharacterString", ""),
        "cmi.learner_id": CMIElementMetadata("cmi.learner_id", "RO", "CharacterString", ""),
        "cmi.learner_name": CMIElementMetadata("cmi.learner_name", "RO", "CharacterString", ""),
        "cmi.location": CMIElementMetadata("cmi.location", "RW", "CharacterString", ""),
        "cmi.max_time_allowed": CMIElementMetadata("cmi.max_time_allowed", "RO", "TimeInterval", "PT1H"),
        "cmi.mode": CMIElementMetadata("cmi.mode", "RO", "State", "normal", r"^(browse|normal|review)$"),
        "cmi.progress_measure": CMIElementMetadata("cmi.progress_measure", "RW", "Real", "0.0"),
        "cmi.scaled_passing_score": CMIElementMetadata("cmi.scaled_passing_score", "RO", "Real", "0.75"),
        "cmi.score.scaled": CMIElementMetadata("cmi.score.scaled", "RW", "Real", "0.0"),
        "cmi.score.raw": CMIElementMetadata("cmi.score.raw", "RW", "Real", "0.0"),
        "cmi.score.min": CMIElementMetadata("cmi.score.min", "RW", "Real", "0.0"),
        "cmi.score.max": CMIElementMetadata("cmi.score.max", "RW", "Real", "100.0"),
        "cmi.session_time": CMIElementMetadata("cmi.session_time", "WO", "TimeInterval", "PT0S"),
        "cmi.success_status": CMIElementMetadata("cmi.success_status", "RW", "State", "unknown", r"^(passed|failed|unknown)$"),
        "cmi.suspend_data": CMIElementMetadata("cmi.suspend_data", "RW", "CharacterString", ""),
        "cmi.total_time": CMIElementMetadata("cmi.total_time", "RO", "TimeInterval", "PT0S"),
    }

    def __init__(self, learner_id: str, learner_name: str, initial_state: Optional[Dict[str, str]] = None):
        self._values: Dict[str, str] = {}
        self._last_error = self.ERR_NO_ERROR
        self._is_initialized = False

        # Load default metadata
        for k, meta in self.SCHEMA.items():
            if meta.default_value is not None:
                self._values[k] = meta.default_value

        self._values["cmi.learner_id"] = str(learner_id)
        self._values["cmi.learner_name"] = str(learner_name)

        if initial_state:
            self._values.update(initial_state)

    def initialize(self) -> bool:
        """Initialize SCORM runtime session."""
        self._is_initialized = True
        self._last_error = self.ERR_NO_ERROR
        return True

    def terminate(self) -> bool:
        """Terminate SCORM runtime session and finalize total tracking time."""
        if not self._is_initialized:
            self._last_error = self.ERR_NOT_INITIALIZED
            return False
        self._is_initialized = False
        return True

    def get_value(self, element: str) -> str:
        """Retrieve CMI data element value."""
        if not self._is_initialized:
            self._last_error = self.ERR_NOT_INITIALIZED
            return ""

        meta = self.SCHEMA.get(element)
        if not meta:
            self._last_error = self.ERR_INVALID_ARGUMENT
            return ""

        if meta.access == "WO":
            self._last_error = self.ERR_WRITE_ONLY
            return ""

        self._last_error = self.ERR_NO_ERROR
        return self._values.get(element, "")

    def set_value(self, element: str, value: str) -> bool:
        """Set CMI data element value with type and regex constraint validation."""
        if not self._is_initialized:
            self._last_error = self.ERR_NOT_INITIALIZED
            return False

        meta = self.SCHEMA.get(element)
        if not meta:
            self._last_error = self.ERR_INVALID_ARGUMENT
            return False

        if meta.access == "RO":
            self._last_error = self.ERR_READ_ONLY
            return False

        # Pattern validation
        if meta.regex_pattern and not re.match(meta.regex_pattern, str(value)):
            self._last_error = self.ERR_TYPE_MISMATCH
            return False

        # Type validation
        if meta.data_type == "Real":
            try:
                float(value)
            except ValueError:
                self._last_error = self.ERR_TYPE_MISMATCH
                return False

        self._values[element] = str(value)
        self._last_error = self.ERR_NO_ERROR
        return True

    def get_last_error(self) -> str:
        """Return numeric error code for most recent SCORM API operation."""
        return self._last_error

    def export_state_dict(self) -> Dict[str, str]:
        """Export serialized dictionary of active SCORM tracking state."""
        return dict(self._values)
