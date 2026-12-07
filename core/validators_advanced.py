"""Enterprise Form, Data Model, and Input Validator Suite."""

from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Tuple
import re


@dataclass
class ValidationRuleResult:
    is_valid: bool
    error_message: Optional[str] = None


class AdvancedDataValidator:
    """Validates structural constraints on user and institutional data."""

    EMAIL_REGEX = re.compile(r'^[a-zA-Z0-9_.+-]+@[a-zA-Z0-9-]+\.[a-zA-Z0-9-.]+$')
    PHONE_REGEX = re.compile(r'^\+?[1-9]\d{1,14}$')
    COURSE_CODE_REGEX = re.compile(r'^[A-Z]{2,4}\s?\d{3,4}[A-Z]?$')

    @classmethod
    def validate_email(cls, email: str) -> ValidationRuleResult:
        if not email or not cls.EMAIL_REGEX.match(email.strip()):
            return ValidationRuleResult(False, "Invalid email address format.")
        return ValidationRuleResult(True)

    @classmethod
    def validate_password_strength(cls, password: str, min_length: int = 8) -> ValidationRuleResult:
        if len(password) < min_length:
            return ValidationRuleResult(False, f"Password must be at least {min_length} characters.")
        if not re.search(r'[A-Z]', password):
            return ValidationRuleResult(False, "Password must contain at least one uppercase letter.")
        if not re.search(r'[a-z]', password):
            return ValidationRuleResult(False, "Password must contain at least one lowercase letter.")
        if not re.search(r'\d', password):
            return ValidationRuleResult(False, "Password must contain at least one number.")
        if not re.search(r'[!@#$%^&*(),.?":{}|<>]', password):
            return ValidationRuleResult(False, "Password must contain at least one special character.")
        return ValidationRuleResult(True)

    @classmethod
    def validate_course_code(cls, code: str) -> ValidationRuleResult:
        if not code or not cls.COURSE_CODE_REGEX.match(code.strip().upper()):
            return ValidationRuleResult(False, "Course code must match standard format (e.g. CS101, MATH204).")
        return ValidationRuleResult(True)

    @classmethod
    def validate_score_range(cls, score: float, min_score: float = 0.0, max_score: float = 100.0) -> ValidationRuleResult:
        if not (min_score <= score <= max_score):
            return ValidationRuleResult(False, f"Score {score} out of bounds [{min_score}, {max_score}].")
        return ValidationRuleResult(True)
