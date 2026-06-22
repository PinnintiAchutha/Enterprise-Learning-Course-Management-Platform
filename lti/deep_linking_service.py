"""LTI Deep Linking 2.0 Content Selection and Message Builder."""

from dataclasses import dataclass
from typing import Any, Dict, List, Optional
import json
import time
import uuid


@dataclass
class DeepLinkItem:
    """LTI resource link content item metadata."""
    title: str
    url: str
    type: str = "ltiResourceLink"
    custom: Optional[Dict[str, str]] = None
    line_item: Optional[Dict[str, Any]] = None


class LTIDeepLinkingService:
    """Constructs JWT response claims for LTI Deep Linking 2.0 item selection."""

    @staticmethod
    def create_response_payload(
        client_id: str,
        deployment_id: str,
        items: List[DeepLinkItem],
        data_claim: Optional[str] = None
    ) -> Dict[str, Any]:
        """Build deep linking response claim conforming to IMS LTI-DL 2.0."""
        content_items = []
        for item in items:
            node = {
                "type": item.type,
                "title": item.title,
                "url": item.url,
            }
            if item.custom:
                node["custom"] = item.custom
            if item.line_item:
                node["lineItem"] = item.line_item
            content_items.append(node)

        payload = {
            "iss": client_id,
            "aud": "https://lms.local/platform",
            "iat": int(time.time()),
            "exp": int(time.time()) + 300,
            "nonce": str(uuid.uuid4()),
            "https://purl.imsglobal.org/spec/lti/claim/message_type": "LtiDeepLinkingResponse",
            "https://purl.imsglobal.org/spec/lti/claim/version": "1.3.0",
            "https://purl.imsglobal.org/spec/lti/claim/deployment_id": deployment_id,
            "https://purl.imsglobal.org/spec/lti-dl/claim/content_items": content_items,
        }
        if data_claim:
            payload["https://purl.imsglobal.org/spec/lti-dl/claim/data"] = data_claim
        return payload
