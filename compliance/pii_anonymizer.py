"""Cryptographic Pseudonymization and Differential Privacy Noise Injector."""

from dataclasses import dataclass
from typing import Any, Dict, List, Optional
import hashlib
import random
import re


class PIIAnonymizer:
    """Anonymizes personally identifiable information for research exports."""

    SALT = "enterprise_lms_research_salt_2026"

    @classmethod
    def pseudonymize_identifier(cls, identifier: str) -> str:
        h = hashlib.sha256(f"{identifier}:{cls.SALT}".encode("utf-8")).hexdigest()
        return f"ANON_{h[:12].upper()}"

    @classmethod
    def mask_email(cls, email: str) -> str:
        if "@" not in email:
            return "user@anon.local"
        user, domain = email.split("@", 1)
        masked_user = user[0] + "***" if len(user) > 1 else "***"
        return f"{masked_user}@{domain}"

    @classmethod
    def add_laplacian_noise(cls, true_value: float, epsilon: float = 1.0, sensitivity: float = 1.0) -> float:
        """Adds Laplace noise for differential privacy protection."""
        b = sensitivity / max(0.01, epsilon)
        u = random.random() - 0.5
        noise = -b * (1.0 if u >= 0 else -1.0) * math.log(1.0 - 2.0 * abs(u)) if abs(u) < 0.5 else 0.0
        return round(true_value + noise, 2)
