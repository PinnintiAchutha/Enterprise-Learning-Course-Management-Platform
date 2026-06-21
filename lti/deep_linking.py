"""LTI Deep Linking 2.0 Response Builder and Content Item Selector.

Generates signed LTI Deep Linking JSON Web Tokens for embedding rich learning resources,
quizzes, assignments, and external tool links into the course curriculum tree.
"""

from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Dict, List, Optional
import time
import uuid


@dataclass
class DeepLinkItem:
    """A selectable external learning content item."""
    type: str  # "ltiResourceLink", "link", "html", "image"
    title: str
    url: Optional[str] = None
    text: Optional[str] = None
    icon_url: Optional[str] = None
    thumbnail_url: Optional[str] = None
    custom: Dict[str, Any] = field(default_factory=dict)
    line_item_score_maximum: Optional[float] = None
    line_item_label: Optional[str] = None

    def to_dict(self) -> Dict[str, Any]:
        """Convert item to LTI Deep Linking 2.0 content item schema."""
        item: Dict[str, Any] = {"type": self.type, "title": self.title}
        if self.url:
            item["url"] = self.url
        if self.text:
            item["text"] = self.text
        if self.icon_url:
            item["icon"] = {"url": self.icon_url}
        if self.thumbnail_url:
            item["thumbnail"] = {"url": self.thumbnail_url}
        if self.custom:
            item["custom"] = self.custom
        if self.line_item_score_maximum is not None:
            item["lineItem"] = {
                "scoreMaximum": self.line_item_score_maximum,
                "label": self.line_item_label or self.title,
            }
        return item


class DeepLinkingResponseBuilder:
    """Constructs LtiDeepLinkingResponse messages."""

    def __init__(self, platform_issuer: str, client_id: str, deployment_id: str):
        self.issuer = platform_issuer
        self.client_id = client_id
        self.deployment_id = deployment_id

    def build_response(
        self,
        content_items: List[DeepLinkItem],
        data_hint: Optional[str] = None,
        msg: Optional[str] = None,
        error_msg: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Generate complete signed Deep Linking JWT claims."""
        now = int(time.time())
        claims: Dict[str, Any] = {
            "iss": self.issuer,
            "aud": [self.client_id],
            "exp": now + 3600,
            "iat": now,
            "nonce": str(uuid.uuid4()),
            "https://purl.imsglobal.org/spec/lti/claim/message_type": "LtiDeepLinkingResponse",
            "https://purl.imsglobal.org/spec/lti/claim/version": "1.3.0",
            "https://purl.imsglobal.org/spec/lti/claim/deployment_id": self.deployment_id,
            "https://purl.imsglobal.org/spec/lti-dl/claim/content_items": [i.to_dict() for i in content_items],
        }
        if data_hint:
            claims["https://purl.imsglobal.org/spec/lti-dl/claim/data"] = data_hint
        if msg:
            claims["https://purl.imsglobal.org/spec/lti-dl/claim/msg"] = msg
        if error_msg:
            claims["https://purl.imsglobal.org/spec/lti-dl/claim/errormsg"] = error_msg
        return claims
