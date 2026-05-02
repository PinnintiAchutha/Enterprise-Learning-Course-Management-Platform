"""Contactless Classroom RFID & Dynamic QR Code Attendance Check-In."""

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional
import hashlib
import time


@dataclass
class CheckInRecord:
    """Recorded student physical or virtual classroom attendance scan."""
    session_id: int
    student_id: int
    auth_method: str  # DYNAMIC_QR, RFID_CARD, BLE_BEACON
    scan_timestamp: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())
    is_verified: bool = True


class ContactlessAttendanceEngine:
    """Generates rotating TOTP-style QR codes and verifies contactless check-ins."""

    @staticmethod
    def generate_rotating_qr_token(session_id: int, secret_salt: str = "lms_attendance_salt", time_step: int = 15) -> str:
        """Generate time-limited dynamic token refreshed every 15 seconds."""
        t_bucket = int(time.time() / time_step)
        raw = f"{session_id}:{t_bucket}:{secret_salt}"
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:10].upper()

    @classmethod
    def verify_qr_checkin(
        cls, session_id: int, submitted_token: str, secret_salt: str = "lms_attendance_salt"
    ) -> bool:
        """Verify token matching current or immediate prior 15s window (clock skew tolerance)."""
        current_tok = cls.generate_rotating_qr_token(session_id, secret_salt, time_step=15)
        # Check current window
        if submitted_token.upper() == current_tok:
            return True
        # Check previous window
        t_prev = int((time.time() - 15) / 15)
        raw_prev = f"{session_id}:{t_prev}:{secret_salt}"
        prev_tok = hashlib.sha256(raw_prev.encode("utf-8")).hexdigest()[:10].upper()
        return submitted_token.upper() == prev_tok
