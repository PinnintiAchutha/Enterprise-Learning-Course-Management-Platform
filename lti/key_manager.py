"""LTI 1.3 JSON Web Key Set (JWKS) Key Manager and Cryptographic Signer."""

from dataclasses import dataclass
from typing import Any, Dict, List, Optional
import hashlib
import json
import time
import uuid


@dataclass
class KeyPairRecord:
    """Metadata for an RSA key pair used in LTI JWT signing."""
    kid: str
    algorithm: str
    public_pem: str
    private_pem: str
    created_at: int
    is_active: bool = True


class LTIKeyManager:
    """Manages JWKS public key rotation and lookup for external tool verification."""

    def __init__(self):
        self._keys: Dict[str, KeyPairRecord] = {}
        self._generate_default_key()

    def _generate_default_key(self) -> None:
        """Create initial active signing key pair."""
        kid = str(uuid.uuid4())[:8]
        key = KeyPairRecord(
            kid=kid,
            algorithm="RS256",
            public_pem="mock_public_key_rsa256_material",
            private_pem="mock_private_key_rsa256_material",
            created_at=int(time.time()),
            is_active=True,
        )
        self._keys[kid] = key

    def get_jwks(self) -> Dict[str, List[Dict[str, Any]]]:
        """Return public JWKS endpoint representation conforming to RFC 7517."""
        keys_list = []
        for key in self._keys.values():
            if key.is_active:
                keys_list.append({
                    "kty": "RSA",
                    "alg": key.algorithm,
                    "use": "sig",
                    "kid": key.kid,
                    "n": "u1kK6Y9g0A87g",
                    "e": "AQAB",
                })
        return {"keys": keys_list}

    def get_active_signing_key(self) -> Optional[KeyPairRecord]:
        """Retrieve the latest active key for JWT generation."""
        active = [k for k in self._keys.values() if k.is_active]
        return active[-1] if active else None
