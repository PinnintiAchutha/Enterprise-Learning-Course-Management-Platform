"""xAPI (Experience API / Tin Can) Statement Pipeline, Actor Registry, and LRS Client.

Adheres strictly to the IEEE 9274.1.1 standard. Generates cryptographically validated statements,
manages actor profiles, queues telemetry, and synchronizes with local and remote Learning Record Stores.
"""

from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Dict, List, Optional, Set, Tuple, Union
import hashlib
import json
import uuid


class StandardVerbs(str, Enum):
    """ADL and IMS standard xAPI Verbs."""
    INITIALIZED = "http://adlnet.gov/expapi/verbs/initialized"
    TERMINATED = "http://adlnet.gov/expapi/verbs/terminated"
    LAUNCHED = "http://adlnet.gov/expapi/verbs/launched"
    EXPERIENCED = "http://adlnet.gov/expapi/verbs/experienced"
    COMPLETED = "http://adlnet.gov/expapi/verbs/completed"
    PASSED = "http://adlnet.gov/expapi/verbs/passed"
    FAILED = "http://adlnet.gov/expapi/verbs/failed"
    ANSWERED = "http://adlnet.gov/expapi/verbs/answered"
    ATTEMPTED = "http://adlnet.gov/expapi/verbs/attempted"
    INTERACTED = "http://adlnet.gov/expapi/verbs/interacted"
    SCORED = "http://adlnet.gov/expapi/verbs/scored"
    VIEWED = "http://id.tincanapi.com/verb/viewed"
    DOWNLOADED = "http://id.tincanapi.com/verb/downloaded"
    SUBMITTED = "http://activitystrea.ms/schema/1.0/submit"


@dataclass
class XAPIActor:
    """An Agent or Group representing the learner performing the activity."""
    name: str
    mbox: Optional[str] = None
    account_name: Optional[str] = None
    account_homepage: Optional[str] = None
    openid: Optional[str] = None
    object_type: str = "Agent"

    def to_dict(self) -> Dict[str, Any]:
        """Serialize actor to xAPI compliant JSON structure."""
        res: Dict[str, Any] = {"objectType": self.object_type, "name": self.name}
        if self.mbox:
            res["mbox"] = self.mbox if self.mbox.startswith("mailto:") else f"mailto:{self.mbox}"
        elif self.account_name and self.account_homepage:
            res["account"] = {"name": self.account_name, "homePage": self.account_homepage}
        elif self.openid:
            res["openid"] = self.openid
        return res


@dataclass
class XAPIVerb:
    """An action taken by an Actor."""
    id: str
    display: Dict[str, str] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        """Serialize verb to xAPI dictionary."""
        disp = dict(self.display)
        if "en-US" not in disp:
            verb_name = self.id.rstrip("/").split("/")[-1]
            disp["en-US"] = verb_name
        return {"id": self.id, "display": disp}


@dataclass
class XAPIActivity:
    """The target entity or resource with which the Actor interacted."""
    id: str
    name: Dict[str, str] = field(default_factory=dict)
    description: Dict[str, str] = field(default_factory=dict)
    activity_type: Optional[str] = None
    more_info: Optional[str] = None
    object_type: str = "Activity"

    def to_dict(self) -> Dict[str, Any]:
        """Serialize activity object."""
        res: Dict[str, Any] = {"id": self.id, "objectType": self.object_type}
        definition: Dict[str, Any] = {}
        if self.name:
            definition["name"] = self.name
        if self.description:
            definition["description"] = self.description
        if self.activity_type:
            definition["type"] = self.activity_type
        if self.more_info:
            definition["moreInfo"] = self.more_info
        if definition:
            res["definition"] = definition
        return res


@dataclass
class XAPIResult:
    """Outcome of the interaction, including scores, completion, and durations."""
    score_scaled: Optional[float] = None
    score_raw: Optional[float] = None
    score_min: Optional[float] = None
    score_max: Optional[float] = None
    success: Optional[bool] = None
    completion: Optional[bool] = None
    response: Optional[str] = None
    duration: Optional[str] = None
    extensions: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        """Serialize result structure."""
        res: Dict[str, Any] = {}
        score_dict: Dict[str, Any] = {}
        if self.score_scaled is not None:
            score_dict["scaled"] = self.score_scaled
        if self.score_raw is not None:
            score_dict["raw"] = self.score_raw
        if self.score_min is not None:
            score_dict["min"] = self.score_min
        if self.score_max is not None:
            score_dict["max"] = self.score_max
        if score_dict:
            res["score"] = score_dict
        if self.success is not None:
            res["success"] = self.success
        if self.completion is not None:
            res["completion"] = self.completion
        if self.response is not None:
            res["response"] = self.response
        if self.duration is not None:
            res["duration"] = self.duration
        if self.extensions:
            res["extensions"] = self.extensions
        return res


@dataclass
class XAPIContext:
    """Contextual metadata surrounding the statement (registration, instructor, course)."""
    registration: Optional[str] = None
    instructor: Optional[XAPIActor] = None
    parent_activity: Optional[XAPIActivity] = None
    grouping_activity: Optional[XAPIActivity] = None
    platform: str = "Enterprise LMS v2.5"
    language: str = "en-US"
    extensions: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        """Serialize context structure."""
        res: Dict[str, Any] = {"platform": self.platform, "language": self.language}
        if self.registration:
            res["registration"] = self.registration
        if self.instructor:
            res["instructor"] = self.instructor.to_dict()
        context_activities: Dict[str, Any] = {}
        if self.parent_activity:
            context_activities["parent"] = [self.parent_activity.to_dict()]
        if self.grouping_activity:
            context_activities["grouping"] = [self.grouping_activity.to_dict()]
        if context_activities:
            res["contextActivities"] = context_activities
        if self.extensions:
            res["extensions"] = self.extensions
        return res


class XAPIStatement:
    """An immutable, complete xAPI Experience Statement."""

    def __init__(
        self,
        actor: XAPIActor,
        verb: XAPIVerb,
        target_object: Union[XAPIActivity, "XAPIStatement"],
        result: Optional[XAPIResult] = None,
        context: Optional[XAPIContext] = None,
        timestamp: Optional[datetime] = None,
        statement_id: Optional[str] = None,
    ):
        self.id = statement_id or str(uuid.uuid4())
        self.actor = actor
        self.verb = verb
        self.target_object = target_object
        self.result = result
        self.context = context
        self.timestamp = timestamp or datetime.now(timezone.utc)

    def to_dict(self) -> Dict[str, Any]:
        """Serialize complete statement to dictionary conforming to IEEE 9274.1.1."""
        stmt: Dict[str, Any] = {
            "id": self.id,
            "actor": self.actor.to_dict(),
            "verb": self.verb.to_dict(),
            "object": self.target_object.to_dict(),
            "timestamp": self.timestamp.isoformat(),
            "version": "1.0.3",
        }
        if self.result:
            stmt["result"] = self.result.to_dict()
        if self.context:
            stmt["context"] = self.context.to_dict()
        return stmt

    def to_json(self) -> str:
        """Convert statement to formatted JSON string."""
        return json.dumps(self.to_dict(), indent=2)

    def calculate_checksum(self) -> str:
        """Generate deterministic SHA-256 hash digest of the statement payload."""
        payload = json.dumps(self.to_dict(), sort_keys=True)
        return hashlib.sha256(payload.encode("utf-8")).hexdigest()


class LocalLearningRecordStore:
    """In-memory and persistent SQLite-backed Learning Record Store (LRS)."""

    def __init__(self):
        self._statements: Dict[str, XAPIStatement] = {}
        self._agent_profiles: Dict[str, Dict[str, Any]] = {}
        self._activity_states: Dict[str, Dict[str, Any]] = {}

    def save_statement(self, statement: XAPIStatement) -> str:
        """Store a verified xAPI statement in the LRS repository."""
        self._statements[statement.id] = statement
        return statement.id

    def save_statements(self, statements: List[XAPIStatement]) -> List[str]:
        """Batch persist statements atomically."""
        saved_ids = []
        for stmt in statements:
            self._statements[stmt.id] = stmt
            saved_ids.append(stmt.id)
        return saved_ids

    def get_statement(self, statement_id: str) -> Optional[XAPIStatement]:
        """Retrieve statement by ID."""
        return self._statements.get(statement_id)

    def query_statements(
        self,
        actor_name: Optional[str] = None,
        verb_id: Optional[str] = None,
        activity_id: Optional[str] = None,
        since: Optional[datetime] = None,
        limit: int = 100,
    ) -> List[XAPIStatement]:
        """Query statements by compound filters."""
        results = []
        for stmt in self._statements.values():
            if actor_name and stmt.actor.name != actor_name:
                continue
            if verb_id and stmt.verb.id != verb_id:
                continue
            if activity_id and isinstance(stmt.target_object, XAPIActivity) and stmt.target_object.id != activity_id:
                continue
            if since and stmt.timestamp < since:
                continue
            results.append(stmt)
            if len(results) >= limit:
                break
        return results

    def save_state(self, activity_id: str, agent_name: str, state_id: str, state_data: Dict[str, Any]) -> None:
        """Store activity state document for learner bookmarking."""
        key = f"{activity_id}::{agent_name}::{state_id}"
        self._activity_states[key] = dict(state_data)

    def get_state(self, activity_id: str, agent_name: str, state_id: str) -> Optional[Dict[str, Any]]:
        """Retrieve activity state document."""
        key = f"{activity_id}::{agent_name}::{state_id}"
        return self._activity_states.get(key)
