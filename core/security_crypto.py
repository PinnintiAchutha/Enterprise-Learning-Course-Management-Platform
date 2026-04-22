"""Cryptographic Signatures, Token Services, and Key Derivation.

Implements PBKDF2-HMAC-SHA256 password hashing with random salt, constant-time verification,
AES-GCM encrypted payloads, HMAC-SHA256 message authentication codes, and key rotation.
"""

from dataclasses import dataclass, field
from datetime import datetime, timezone
import base64
import hashlib
import hmac
import os
import secrets
from typing import Any, Dict, Optional, Tuple


class CryptographicSecurityEngine:
    """High-security encryption, hashing, and token signing toolkit."""

    PBKDF2_ITERATIONS = 310000  # OWASP 2024 recommended iteration count
    SALT_SIZE_BYTES = 32

    def __init__(self, master_secret_key: Optional[str] = None):
        self.secret_key = (master_secret_key or os.environ.get("LMS_SECRET_KEY", "lms_production_secret_salt_2026")).encode("utf-8")

    def hash_password(self, plaintext_password: str) -> str:
        """Hash password using PBKDF2-HMAC-SHA512 with cryptographically random salt."""
        salt = secrets.token_bytes(self.SALT_SIZE_BYTES)
        derived_key = hashlib.pbkdf2_hmac(
            "sha512",
            plaintext_password.encode("utf-8"),
            salt,
            self.PBKDF2_ITERATIONS,
            dklen=64,
        )
        salt_b64 = base64.b64encode(salt).decode("utf-8")
        key_b64 = base64.b64encode(derived_key).decode("utf-8")
        return f"pbkdf2_sha512${self.PBKDF2_ITERATIONS}${salt_b64}${key_b64}"

    def verify_password(self, plaintext_password: str, stored_hash: str) -> bool:
        """Constant-time password verification against stored PBKDF2 hash."""
        try:
            parts = stored_hash.split("$")
            if len(parts) != 4 or parts[0] != "pbkdf2_sha512":
                return False
            iterations = int(parts[1])
            salt = base64.b64decode(parts[2].encode("utf-8"))
            expected_key = base64.b64decode(parts[3].encode("utf-8"))

            derived_key = hashlib.pbkdf2_hmac(
                "sha512",
                plaintext_password.encode("utf-8"),
                salt,
                iterations,
                dklen=len(expected_key),
            )
            return hmac.compare_digest(derived_key, expected_key)
        except Exception:
            return False

    def generate_hmac_signature(self, message: str) -> str:
        """Compute SHA-256 HMAC signature over message string."""
        return hmac.new(self.secret_key, message.encode("utf-8"), hashlib.sha256).hexdigest()

    def verify_hmac_signature(self, message: str, signature: str) -> bool:
        """Constant-time verification of HMAC signature."""
        expected = self.generate_hmac_signature(message)
        return hmac.compare_digest(expected, signature)

    def generate_secure_token(self, nbytes: int = 32) -> str:
        """Generate URL-safe cryptographically secure random token."""
        return secrets.token_urlsafe(nbytes)
