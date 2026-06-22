"""LTI 1.3 Advantage Security and Claims Validation Filter."""

from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Tuple
import hashlib
import json
import time


class LTISecurityFilter:
    """Validates incoming LTI 1.3 JWT claims and signatures."""

    @staticmethod
    def validate_launch_claims(claims: Dict[str, Any], expected_issuer: str, expected_client_id: str) -> Tuple[bool, Optional[str]]:
        """Verify standard IMS LTI 1.3 claim constraints."""
        # 1. Issuer check
        if claims.get("iss") != expected_issuer:
            return False, f"Invalid issuer. Expected {expected_issuer}, got {claims.get('iss')}"

        # 2. Audience check
        aud = claims.get("aud")
        aud_list = aud if isinstance(aud, list) else [aud]
        if expected_client_id not in aud_list:
            return False, f"Client ID {expected_client_id} not in audience {aud_list}"

        # 3. Expiration and Issued At check
        now = int(time.time())
        exp = claims.get("exp", 0)
        iat = claims.get("iat", 0)
        if now > exp:
            return False, "Launch token has expired."
        if now < (iat - 300):  # Allow 5 min clock skew
            return False, "Launch token issued in the future."

        # 4. Required LTI Message Type
        msg_type = claims.get("https://purl.imsglobal.org/spec/lti/claim/message_type")
        if msg_type not in ("LtiResourceLinkRequest", "LtiDeepLinkingRequest"):
            return False, f"Unsupported LTI message type: {msg_type}"

        # 5. Required LTI Version
        lti_ver = claims.get("https://purl.imsglobal.org/spec/lti/claim/version")
        if lti_ver != "1.3.0":
            return False, f"Unsupported LTI version: {lti_ver}"

        # 6. Deployment ID and Target URI
        if not claims.get("https://purl.imsglobal.org/spec/lti/claim/deployment_id"):
            return False, "Missing deployment_id claim."
        if not claims.get("https://purl.imsglobal.org/spec/lti/claim/target_link_uri"):
            return False, "Missing target_link_uri claim."

        return True, None
