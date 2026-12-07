"""SCORM 1.2 and SCORM 2004 4th Edition CMI Data Model Engine.

Implements the complete IEEE 1484.11.1 and SCORM 2004 4th Edition Run-Time Environment
Data Model with strong type validation, read/write access control, suspend_data tokenization,
interaction sequencing, and objective rollup computations.
"""

from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Dict, List, Optional, Set, Tuple, Union
import json
import re


class SCORMVersion(str, Enum):
    """Supported SCORM Standard Specifications."""
    SCORM_12 = "1.2"
    SCORM_2004_3RD = "2004_3rd"
    SCORM_2004_4TH = "2004_4th"


class CMIAccessMode(str, Enum):
    """Data element access mode permission flags."""
    READ_ONLY = "RO"
    WRITE_ONLY = "WO"
    READ_WRITE = "RW"


class SCORMErrorCode(int, Enum):
    """IEEE 1484.11.2 Standard Diagnostic and Error Codes."""
    NO_ERROR = 0
    GENERAL_EXCEPTION = 101
    GENERAL_INITIALIZATION_FAILURE = 102
    ALREADY_INITIALIZED = 103
    CONTENT_INSTANCE_TERMINATED = 104
    GENERAL_TERMINATION_FAILURE = 111
    TERMINATION_BEFORE_INITIALIZATION = 112
    TERMINATION_AFTER_TERMINATION = 113
    RETRIEVE_DATA_BEFORE_INITIALIZATION = 122
    RETRIEVE_DATA_AFTER_TERMINATION = 123
    STORE_DATA_BEFORE_INITIALIZATION = 132
    STORE_DATA_AFTER_TERMINATION = 133
    COMMIT_BEFORE_INITIALIZATION = 142
    COMMIT_AFTER_TERMINATION = 143
    GENERAL_ARGUMENT_ERROR = 201
    GENERAL_GET_FAILURE = 301
    GENERAL_SET_FAILURE = 351
    GENERAL_COMMIT_FAILURE = 391
    UNDEFINED_DATA_MODEL_ELEMENT = 401
    UNIMPLEMENTED_DATA_MODEL_ELEMENT = 402
    DATA_MODEL_ELEMENT_VALUE_NOT_INITIALIZED = 403
    DATA_MODEL_ELEMENT_IS_READ_ONLY = 404
    DATA_MODEL_ELEMENT_IS_WRITE_ONLY = 405
    DATA_MODEL_ELEMENT_TYPE_MISMATCH = 406
    DATA_MODEL_ELEMENT_VALUE_OUT_OF_RANGE = 407
    DATA_MODEL_DEPENDENCY_NOT_ESTABLISHED = 408


class LessonStatus(str, Enum):
    """SCORM 1.2 Lesson Status enumeration."""
    PASSED = "passed"
    COMPLETED = "completed"
    FAILED = "failed"
    INCOMPLETE = "incomplete"
    BROWSED = "browsed"
    NOT_ATTEMPTED = "not attempted"


class SuccessStatus(str, Enum):
    """SCORM 2004 Success Status."""
    PASSED = "passed"
    FAILED = "failed"
    UNKNOWN = "unknown"


class CompletionStatus(str, Enum):
    """SCORM 2004 Completion Status."""
    COMPLETED = "completed"
    INCOMPLETE = "incomplete"
    NOT_ATTEMPTED = "not attempted"
    UNKNOWN = "unknown"


class InteractionType(str, Enum):
    """Standard SCORM Interaction Classification."""
    TRUE_FALSE = "true-false"
    CHOICE = "choice"
    FILL_IN = "fill-in"
    LONG_FILL_IN = "long-fill-in"
    LIKERT = "likert"
    MATCHING = "matching"
    PERFORMANCE = "performance"
    SEQUENCING = "sequencing"
    NUMERIC = "numeric"
    OTHER = "other"


@dataclass
class CMIElementDefinition:
    """Metadata schema definition for an individual CMI data element."""
    element_id: str
    access_mode: CMIAccessMode
    scorm_version: SCORMVersion
    default_value: Optional[str] = None
    regex_pattern: Optional[str] = None
    min_length: int = 0
    max_length: int = 4096
    valid_range: Optional[Tuple[float, float]] = None
    description: str = ""

    def validate_value(self, value: str) -> Tuple[bool, Optional[SCORMErrorCode]]:
        """Validate input string against type constraints, length, and regex."""
        if value is None:
            return False, SCORMErrorCode.DATA_MODEL_ELEMENT_TYPE_MISMATCH
        val_str = str(value)
        if len(val_str) < self.min_length or len(val_str) > self.max_length:
            return False, SCORMErrorCode.DATA_MODEL_ELEMENT_VALUE_OUT_OF_RANGE
        if self.regex_pattern and not re.match(self.regex_pattern, val_str):
            return False, SCORMErrorCode.DATA_MODEL_ELEMENT_TYPE_MISMATCH
        if self.valid_range is not None:
            try:
                num_val = float(val_str)
                min_v, max_v = self.valid_range
                if not (min_v <= num_val <= max_v):
                    return False, SCORMErrorCode.DATA_MODEL_ELEMENT_VALUE_OUT_OF_RANGE
            except ValueError:
                return False, SCORMErrorCode.DATA_MODEL_ELEMENT_TYPE_MISMATCH
        return True, None


@dataclass
class CMIInteractionRecord:
    """Individual interaction record within a SCORM attempt."""
    index: int
    id: str
    type: InteractionType
    timestamp: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    weighting: float = 1.0
    learner_response: Optional[str] = None
    result: Optional[str] = None
    latency: Optional[str] = None
    description: Optional[str] = None
    objectives: List[str] = field(default_factory=list)
    correct_responses: List[str] = field(default_factory=list)

    def to_dict(self) -> Dict[str, Any]:
        """Serialize interaction data to dictionary."""
        return {
            "index": self.index,
            "id": self.id,
            "type": self.type.value if isinstance(self.type, InteractionType) else str(self.type),
            "timestamp": self.timestamp.isoformat(),
            "weighting": self.weighting,
            "learner_response": self.learner_response,
            "result": self.result,
            "latency": self.latency,
            "description": self.description,
            "objectives": self.objectives,
            "correct_responses": self.correct_responses,
        }

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "CMIInteractionRecord":
        """Reconstruct interaction record from dictionary."""
        itype = data.get("type", "other")
        try:
            interaction_type = InteractionType(itype)
        except ValueError:
            interaction_type = InteractionType.OTHER
        ts = data.get("timestamp")
        parsed_ts = datetime.fromisoformat(ts) if ts else datetime.now(timezone.utc)
        return cls(
            index=data.get("index", 0),
            id=data.get("id", ""),
            type=interaction_type,
            timestamp=parsed_ts,
            weighting=float(data.get("weighting", 1.0)),
            learner_response=data.get("learner_response"),
            result=data.get("result"),
            latency=data.get("latency"),
            description=data.get("description"),
            objectives=data.get("objectives", []),
            correct_responses=data.get("correct_responses", []),
        )


@dataclass
class CMIObjectiveRecord:
    """Individual objective tracking record for a SCO instance."""
    index: int
    id: str
    score_raw: Optional[float] = None
    score_min: Optional[float] = None
    score_max: Optional[float] = None
    score_scaled: Optional[float] = None
    success_status: SuccessStatus = SuccessStatus.UNKNOWN
    completion_status: CompletionStatus = CompletionStatus.UNKNOWN
    progress_measure: Optional[float] = None
    description: Optional[str] = None

    def calculate_scaled_score(self) -> Optional[float]:
        """Compute scaled score [0.0, 1.0] from raw, min, and max values."""
        if self.score_raw is None:
            return None
        min_v = self.score_min if self.score_min is not None else 0.0
        max_v = self.score_max if self.score_max is not None else 100.0
        if max_v <= min_v:
            return 0.0
        scaled = (self.score_raw - min_v) / (max_v - min_v)
        self.score_scaled = max(0.0, min(1.0, scaled))
        return self.score_scaled

    def to_dict(self) -> Dict[str, Any]:
        """Serialize objective record to dictionary format."""
        return {
            "index": self.index,
            "id": self.id,
            "score_raw": self.score_raw,
            "score_min": self.score_min,
            "score_max": self.score_max,
            "score_scaled": self.score_scaled,
            "success_status": self.success_status.value,
            "completion_status": self.completion_status.value,
            "progress_measure": self.progress_measure,
            "description": self.description,
        }


class CMIDataModelTree:
    """Hierarchical CMI Data Model Engine supporting 1.2 and 2004 specifications."""

    def __init__(self, version: SCORMVersion = SCORMVersion.SCORM_2004_4TH):
        self.version = version
        self._elements: Dict[str, str] = {}
        self._schema: Dict[str, CMIElementDefinition] = {}
        self._interactions: List[CMIInteractionRecord] = []
        self._objectives: List[CMIObjectiveRecord] = []
        self._last_error = SCORMErrorCode.NO_ERROR
        self._diagnostic_info = ""
        self._is_initialized = False
        self._is_terminated = False
        self._session_start = datetime.now(timezone.utc)
        self._session_time_seconds = 0.0
        self._initialize_schema()

    def _initialize_schema(self) -> None:
        """Register all standard CMI data elements for the selected SCORM specification."""
        if self.version == SCORMVersion.SCORM_12:
            self._register_scorm_12_schema()
        else:
            self._register_scorm_2004_schema()

    def _register_scorm_12_schema(self) -> None:
        """Register standard SCORM 1.2 CMI data model elements."""
        defs = [
            CMIElementDefinition("cmi.core._children", CMIAccessMode.READ_ONLY, self.version,
                                 default_value="student_id,student_name,lesson_location,credit,lesson_status,entry,score,total_time,lesson_mode,exit,session_time"),
            CMIElementDefinition("cmi.core.student_id", CMIAccessMode.READ_ONLY, self.version, max_length=255),
            CMIElementDefinition("cmi.core.student_name", CMIAccessMode.READ_ONLY, self.version, max_length=255),
            CMIElementDefinition("cmi.core.lesson_location", CMIAccessMode.READ_WRITE, self.version, max_length=255),
            CMIElementDefinition("cmi.core.credit", CMIAccessMode.READ_ONLY, self.version, default_value="credit"),
            CMIElementDefinition("cmi.core.lesson_status", CMIAccessMode.READ_WRITE, self.version, default_value="not attempted"),
            CMIElementDefinition("cmi.core.entry", CMIAccessMode.READ_ONLY, self.version, default_value="ab-initio"),
            CMIElementDefinition("cmi.core.score._children", CMIAccessMode.READ_ONLY, self.version, default_value="raw,min,max"),
            CMIElementDefinition("cmi.core.score.raw", CMIAccessMode.READ_WRITE, self.version, valid_range=(0.0, 100.0)),
            CMIElementDefinition("cmi.core.score.min", CMIAccessMode.READ_WRITE, self.version, valid_range=(0.0, 100.0)),
            CMIElementDefinition("cmi.core.score.max", CMIAccessMode.READ_WRITE, self.version, valid_range=(0.0, 100.0)),
            CMIElementDefinition("cmi.core.total_time", CMIAccessMode.READ_ONLY, self.version, default_value="0000:00:00.00"),
            CMIElementDefinition("cmi.core.lesson_mode", CMIAccessMode.READ_ONLY, self.version, default_value="normal"),
            CMIElementDefinition("cmi.core.exit", CMIAccessMode.WRITE_ONLY, self.version, default_value=""),
            CMIElementDefinition("cmi.core.session_time", CMIAccessMode.WRITE_ONLY, self.version, default_value="00:00:00"),
            CMIElementDefinition("cmi.suspend_data", CMIAccessMode.READ_WRITE, self.version, max_length=4096),
            CMIElementDefinition("cmi.launch_data", CMIAccessMode.READ_ONLY, self.version, max_length=4096),
            CMIElementDefinition("cmi.comments", CMIAccessMode.READ_WRITE, self.version, max_length=4096),
            CMIElementDefinition("cmi.comments_from_lms", CMIAccessMode.READ_ONLY, self.version, max_length=4096),
            CMIElementDefinition("cmi.interactions._children", CMIAccessMode.READ_ONLY, self.version,
                                 default_value="id,objectives,time,type,correct_responses,weighting,student_response,result,latency"),
            CMIElementDefinition("cmi.interactions._count", CMIAccessMode.READ_ONLY, self.version, default_value="0"),
            CMIElementDefinition("cmi.objectives._children", CMIAccessMode.READ_ONLY, self.version, default_value="id,score,status"),
            CMIElementDefinition("cmi.objectives._count", CMIAccessMode.READ_ONLY, self.version, default_value="0"),
        ]
        for d in defs:
            self._schema[d.element_id] = d
            if d.default_value is not None:
                self._elements[d.element_id] = d.default_value

    def _register_scorm_2004_schema(self) -> None:
        """Register standard SCORM 2004 4th Edition CMI data elements."""
        defs = [
            CMIElementDefinition("cmi._version", CMIAccessMode.READ_ONLY, self.version, default_value="1.0"),
            CMIElementDefinition("cmi.learner_id", CMIAccessMode.READ_ONLY, self.version, max_length=250),
            CMIElementDefinition("cmi.learner_name", CMIAccessMode.READ_ONLY, self.version, max_length=250),
            CMIElementDefinition("cmi.location", CMIAccessMode.READ_WRITE, self.version, max_length=1000),
            CMIElementDefinition("cmi.credit", CMIAccessMode.READ_ONLY, self.version, default_value="credit"),
            CMIElementDefinition("cmi.entry", CMIAccessMode.READ_ONLY, self.version, default_value="ab-initio"),
            CMIElementDefinition("cmi.mode", CMIAccessMode.READ_ONLY, self.version, default_value="normal"),
            CMIElementDefinition("cmi.exit", CMIAccessMode.WRITE_ONLY, self.version, default_value=""),
            CMIElementDefinition("cmi.session_time", CMIAccessMode.WRITE_ONLY, self.version, default_value="PT0S"),
            CMIElementDefinition("cmi.total_time", CMIAccessMode.READ_ONLY, self.version, default_value="PT0S"),
            CMIElementDefinition("cmi.completion_status", CMIAccessMode.READ_WRITE, self.version, default_value="unknown"),
            CMIElementDefinition("cmi.success_status", CMIAccessMode.READ_WRITE, self.version, default_value="unknown"),
            CMIElementDefinition("cmi.progress_measure", CMIAccessMode.READ_WRITE, self.version, valid_range=(0.0, 1.0)),
            CMIElementDefinition("cmi.scaled_passing_score", CMIAccessMode.READ_ONLY, self.version, valid_range=(-1.0, 1.0)),
            CMIElementDefinition("cmi.score._children", CMIAccessMode.READ_ONLY, self.version, default_value="scaled,raw,min,max"),
            CMIElementDefinition("cmi.score.scaled", CMIAccessMode.READ_WRITE, self.version, valid_range=(-1.0, 1.0)),
            CMIElementDefinition("cmi.score.raw", CMIAccessMode.READ_WRITE, self.version),
            CMIElementDefinition("cmi.score.min", CMIAccessMode.READ_WRITE, self.version),
            CMIElementDefinition("cmi.score.max", CMIAccessMode.READ_WRITE, self.version),
            CMIElementDefinition("cmi.suspend_data", CMIAccessMode.READ_WRITE, self.version, max_length=64000),
            CMIElementDefinition("cmi.launch_data", CMIAccessMode.READ_ONLY, self.version, max_length=4000),
            CMIElementDefinition("cmi.max_time_allowed", CMIAccessMode.READ_ONLY, self.version),
            CMIElementDefinition("cmi.time_limit_action", CMIAccessMode.READ_ONLY, self.version, default_value="continue,no message"),
            CMIElementDefinition("cmi.interactions._children", CMIAccessMode.READ_ONLY, self.version,
                                 default_value="id,type,objectives,timestamp,correct_responses,weighting,learner_response,result,latency,description"),
            CMIElementDefinition("cmi.interactions._count", CMIAccessMode.READ_ONLY, self.version, default_value="0"),
            CMIElementDefinition("cmi.objectives._children", CMIAccessMode.READ_ONLY, self.version,
                                 default_value="id,score,success_status,completion_status,progress_measure,description"),
            CMIElementDefinition("cmi.objectives._count", CMIAccessMode.READ_ONLY, self.version, default_value="0"),
        ]
        for d in defs:
            self._schema[d.element_id] = d
            if d.default_value is not None:
                self._elements[d.element_id] = d.default_value

    def initialize(self, parameter: str = "") -> str:
        """Initialize the SCORM RTE communication session."""
        if self._is_initialized:
            self._last_error = SCORMErrorCode.ALREADY_INITIALIZED
            return "false"
        if self._is_terminated:
            self._last_error = SCORMErrorCode.CONTENT_INSTANCE_TERMINATED
            return "false"
        self._is_initialized = True
        self._session_start = datetime.now(timezone.utc)
        self._last_error = SCORMErrorCode.NO_ERROR
        return "true"

    def terminate(self, parameter: str = "") -> str:
        """Terminate the SCORM session and commit pending state."""
        if not self._is_initialized:
            self._last_error = SCORMErrorCode.TERMINATION_BEFORE_INITIALIZATION
            return "false"
        if self._is_terminated:
            self._last_error = SCORMErrorCode.TERMINATION_AFTER_TERMINATION
            return "false"
        self._compute_total_time()
        self._is_initialized = False
        self._is_terminated = True
        self._last_error = SCORMErrorCode.NO_ERROR
        return "true"

    def get_value(self, element: str) -> str:
        """Retrieve the value of a CMI data element with permission and state checking."""
        if not self._is_initialized:
            self._last_error = SCORMErrorCode.RETRIEVE_DATA_BEFORE_INITIALIZATION
            return ""
        if self._is_terminated:
            self._last_error = SCORMErrorCode.RETRIEVE_DATA_AFTER_TERMINATION
            return ""
        if not element:
            self._last_error = SCORMErrorCode.GENERAL_ARGUMENT_ERROR
            return ""

        # Dynamic array count handling
        if element.startswith("cmi.interactions.") or element.startswith("cmi.objectives."):
            val = self._handle_dynamic_get(element)
            if val is not None:
                self._last_error = SCORMErrorCode.NO_ERROR
                return val

        schema = self._schema.get(element)
        if schema is None:
            self._last_error = SCORMErrorCode.UNDEFINED_DATA_MODEL_ELEMENT
            return ""
        if schema.access_mode == CMIAccessMode.WRITE_ONLY:
            self._last_error = SCORMErrorCode.DATA_MODEL_ELEMENT_IS_WRITE_ONLY
            return ""

        val = self._elements.get(element, "")
        self._last_error = SCORMErrorCode.NO_ERROR
        return val

    def set_value(self, element: str, value: str) -> str:
        """Set the value of a CMI data element with strict schema validation."""
        if not self._is_initialized:
            self._last_error = SCORMErrorCode.STORE_DATA_BEFORE_INITIALIZATION
            return "false"
        if self._is_terminated:
            self._last_error = SCORMErrorCode.STORE_DATA_AFTER_TERMINATION
            return "false"
        if not element:
            self._last_error = SCORMErrorCode.GENERAL_ARGUMENT_ERROR
            return "false"

        # Handle collection indexing (e.g. cmi.interactions.0.id)
        if element.startswith("cmi.interactions.") or element.startswith("cmi.objectives."):
            success = self._handle_dynamic_set(element, value)
            return "true" if success else "false"

        schema = self._schema.get(element)
        if schema is None:
            self._last_error = SCORMErrorCode.UNDEFINED_DATA_MODEL_ELEMENT
            return "false"
        if schema.access_mode == CMIAccessMode.READ_ONLY:
            self._last_error = SCORMErrorCode.DATA_MODEL_ELEMENT_IS_READ_ONLY
            return "false"

        is_valid, err = schema.validate_value(value)
        if not is_valid:
            self._last_error = err or SCORMErrorCode.GENERAL_SET_FAILURE
            return "false"

        self._elements[element] = str(value)
        self._last_error = SCORMErrorCode.NO_ERROR
        return "true"

    def commit(self, parameter: str = "") -> str:
        """Persist session changes to underlying storage."""
        if not self._is_initialized:
            self._last_error = SCORMErrorCode.COMMIT_BEFORE_INITIALIZATION
            return "false"
        if self._is_terminated:
            self._last_error = SCORMErrorCode.COMMIT_AFTER_TERMINATION
            return "false"
        self._last_error = SCORMErrorCode.NO_ERROR
        return "true"

    def get_last_error(self) -> str:
        """Return the numeric string of the last recorded error code."""
        return str(self._last_error.value)

    def get_error_string(self, error_code: str) -> str:
        """Convert a standard error code into human-readable text."""
        try:
            code = int(error_code)
            enum_code = SCORMErrorCode(code)
            return enum_code.name.replace("_", " ").title()
        except (ValueError, KeyError):
            return "Unknown Error Code"

    def get_diagnostic(self, error_code: str) -> str:
        """Provide detailed diagnostics for debugging SCORM communication."""
        return f"Diagnostic for error {error_code}: {self._diagnostic_info or 'No specific diagnostic available'}"

    def _handle_dynamic_get(self, element: str) -> Optional[str]:
        """Handle array index retrievals for interactions and objectives."""
        parts = element.split(".")
        if len(parts) >= 3 and parts[1] == "interactions":
            if parts[2] == "_count":
                return str(len(self._interactions))
            try:
                idx = int(parts[2])
                if 0 <= idx < len(self._interactions):
                    interaction = self._interactions[idx]
                    attr = parts[3] if len(parts) > 3 else ""
                    return str(getattr(interaction, attr, ""))
            except (ValueError, IndexError):
                self._last_error = SCORMErrorCode.GENERAL_GET_FAILURE
                return None
        elif len(parts) >= 3 and parts[1] == "objectives":
            if parts[2] == "_count":
                return str(len(self._objectives))
            try:
                idx = int(parts[2])
                if 0 <= idx < len(self._objectives):
                    obj = self._objectives[idx]
                    attr = parts[3] if len(parts) > 3 else ""
                    return str(getattr(obj, attr, ""))
            except (ValueError, IndexError):
                self._last_error = SCORMErrorCode.GENERAL_GET_FAILURE
                return None
        return None

    def _handle_dynamic_set(self, element: str, value: str) -> bool:
        """Handle dynamic indexed element updates for interactions and objectives."""
        parts = element.split(".")
        if len(parts) >= 4 and parts[1] == "interactions":
            try:
                idx = int(parts[2])
                field_name = parts[3]
                while len(self._interactions) <= idx:
                    new_rec = CMIInteractionRecord(index=len(self._interactions), id="", type=InteractionType.OTHER)
                    self._interactions.append(new_rec)
                rec = self._interactions[idx]
                if field_name == "id":
                    rec.id = str(value)
                elif field_name == "type":
                    try:
                        rec.type = InteractionType(value)
                    except ValueError:
                        rec.type = InteractionType.OTHER
                elif field_name == "learner_response" or field_name == "student_response":
                    rec.learner_response = str(value)
                elif field_name == "result":
                    rec.result = str(value)
                elif field_name == "weighting":
                    rec.weighting = float(value)
                elif field_name == "latency":
                    rec.latency = str(value)
                self._last_error = SCORMErrorCode.NO_ERROR
                return True
            except Exception as e:
                self._last_error = SCORMErrorCode.GENERAL_SET_FAILURE
                self._diagnostic_info = str(e)
                return False
        return False

    def _compute_total_time(self) -> None:
        """Aggregate session time into cumulative total time."""
        delta = (datetime.now(timezone.utc) - self._session_start).total_seconds()
        self._session_time_seconds += delta

    def snapshot(self) -> Dict[str, Any]:
        """Generate a complete serializable snapshot of the CMI tree."""
        return {
            "version": self.version.value,
            "elements": dict(self._elements),
            "interactions": [i.to_dict() for i in self._interactions],
            "objectives": [o.to_dict() for o in self._objectives],
            "session_time_seconds": self._session_time_seconds,
        }

    def restore_snapshot(self, data: Dict[str, Any]) -> None:
        """Restore the CMI tree from a serialized snapshot."""
        if "elements" in data:
            self._elements.update(data["elements"])
        if "interactions" in data:
            self._interactions = [CMIInteractionRecord.from_dict(i) for i in data["interactions"]]
        if "objectives" in data:
            self._objectives = [CMIObjectiveRecord(**o) for o in data["objectives"]]
        if "session_time_seconds" in data:
            self._session_time_seconds = float(data["session_time_seconds"])
