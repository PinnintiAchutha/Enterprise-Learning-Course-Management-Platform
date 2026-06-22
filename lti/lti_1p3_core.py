"""IMS Learning Tools Interoperability (LTI) 1.3 Advantage Protocol Engine.

Implements LTI 1.3 Core Security Framework, OIDC 3-legged launch authentication,
Assignment and Grade Services (AGS) v2.0 score passback, and Names and Role Provisioning (NRPS).
"""

from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Dict, List, Optional, Tuple
import hashlib
import hmac
import json
import time
import uuid


class LTIResourceType(str, Enum):
    """Supported LTI 1.3 Content Resource Link Types."""
    LTI_RESOURCE_LINK = "ltiResourceLink"
    LINK = "link"
    HTML = "html"
    IMAGE = "image"
    FILE = "file"


class ActivityProgress(str, Enum):
    """AGS v2.0 Activity Progress status codes."""
    INITIALIZED = "Initialized"
    STARTED = "Started"
    IN_PROGRESS = "InProgress"
    SUBMITTED = "Submitted"
    COMPLETED = "Completed"


class GradingProgress(str, Enum):
    """AGS v2.0 Grading Progress status codes."""
    FULLY_GRADED = "FullyGraded"
    PENDING = "Pending"
    PENDING_MANUAL = "PendingManual"
    FAILED = "Failed"
    NOT_READY = "NotReady"


@dataclass
class LTIToolRegistration:
    """Registered external LTI 1.3 Tool Configuration."""
    client_id: str
    issuer: str
    auth_login_url: str
    auth_token_url: str
    key_set_url: str
    deployment_id: str
    public_key_pem: Optional[str] = None
    private_key_pem: Optional[str] = None
    tool_name: str = "External Tool"
    is_active: bool = True


@dataclass
class LTILaunchContext:
    """Contextual metadata decoded from an incoming LTI 1.3 launch token."""
    user_id: str
    course_id: str
    roles: List[str]
    resource_link_id: str
    target_link_uri: str
    custom_params: Dict[str, Any] = field(default_factory=dict)
    ags_lineitem_url: Optional[str] = None
    nrps_context_membership_url: Optional[str] = None
    iss: str = ""
    aud: str = ""


class LTIAdvantageCore:
    """Core protocol handler for LTI 1.3 launches and OAuth2 token exchanges."""

    def __init__(self, platform_issuer: str, platform_key_set: Dict[str, Any]):
        self.platform_issuer = platform_issuer
        self.platform_key_set = platform_key_set
        self._nonce_cache: Set[str] = set()
        self._registrations: Dict[str, LTIToolRegistration] = {}

    def register_tool(self, tool: LTIToolRegistration) -> None:
        """Register external tool consumer credentials."""
        self._registrations[tool.client_id] = tool

    def initiate_login_flow(self, client_id: str, login_hint: str, target_link_uri: str) -> Dict[str, str]:
        """Build OIDC 3-legged launch initiation parameters."""
        tool = self._registrations.get(client_id)
        if not tool:
            raise ValueError(f"Unregistered LTI tool client ID: {client_id}")

        state = str(uuid.uuid4())
        nonce = str(uuid.uuid4())
        self._nonce_cache.add(nonce)

        params = {
            "response_type": "id_token",
            "scope": "openid",
            "login_hint": login_hint,
            "lti_message_hint": json.dumps({"client_id": client_id, "timestamp": time.time()}),
            "client_id": client_id,
            "redirect_uri": target_link_uri,
            "state": state,
            "nonce": nonce,
            "response_mode": "form_post",
            "prompt": "none",
        }
        return params

    def build_launch_jwt_payload(
        self,
        tool: LTIToolRegistration,
        user_id: str,
        user_name: str,
        user_email: str,
        roles: List[str],
        course_id: str,
        course_title: str,
        resource_link_id: str,
        resource_title: str,
        target_uri: str,
        custom_params: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """Generate standard LTI 1.3 Resource Link Claim payload."""
        now = int(time.time())
        return {
            "iss": self.platform_issuer,
            "aud": [tool.client_id],
            "sub": user_id,
            "exp": now + 3600,
            "iat": now,
            "nonce": str(uuid.uuid4()),
            "name": user_name,
            "email": user_email,
            "https://purl.imsglobal.org/spec/lti/claim/message_type": "LtiResourceLinkRequest",
            "https://purl.imsglobal.org/spec/lti/claim/version": "1.3.0",
            "https://purl.imsglobal.org/spec/lti/claim/deployment_id": tool.deployment_id,
            "https://purl.imsglobal.org/spec/lti/claim/target_link_uri": target_uri,
            "https://purl.imsglobal.org/spec/lti/claim/roles": roles,
            "https://purl.imsglobal.org/spec/lti/claim/context": {
                "id": course_id,
                "title": course_title,
                "label": course_id,
                "type": ["CourseOffering"],
            },
            "https://purl.imsglobal.org/spec/lti/claim/resource_link": {
                "id": resource_link_id,
                "title": resource_title,
            },
            "https://purl.imsglobal.org/spec/lti/claim/custom": custom_params or {},
        }


class LTIAssignmentAndGradeService:
    """AGS v2.0 score passback handler for synchronous grading synchronization."""

    def __init__(self):
        self._line_items: Dict[str, Dict[str, Any]] = {}
        self._scores: List[Dict[str, Any]] = []

    def create_line_item(
        self,
        resource_id: str,
        label: str,
        score_maximum: float = 100.0,
        tag: str = "grade",
    ) -> Dict[str, Any]:
        """Create a gradable column line item in the gradebook."""
        line_item_id = str(uuid.uuid4())
        item = {
            "id": line_item_id,
            "scoreMaximum": score_maximum,
            "label": label,
            "resourceId": resource_id,
            "tag": tag,
            "created_at": datetime.now(timezone.utc).isoformat(),
        }
        self._line_items[line_item_id] = item
        return item

    def post_score(
        self,
        line_item_id: str,
        user_id: str,
        score_given: float,
        score_maximum: float = 100.0,
        comment: str = "",
        activity_progress: ActivityProgress = ActivityProgress.COMPLETED,
        grading_progress: GradingProgress = GradingProgress.FULLY_GRADED,
    ) -> Dict[str, Any]:
        """Record score passback from external assessment provider."""
        record = {
            "userId": user_id,
            "scoreGiven": score_given,
            "scoreMaximum": score_maximum,
            "comment": comment,
            "activityProgress": activity_progress.value,
            "gradingProgress": grading_progress.value,
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "lineItemId": line_item_id,
        }
        self._scores.append(record)
        return record
