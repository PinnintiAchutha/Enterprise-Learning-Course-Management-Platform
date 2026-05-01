"""Classroom Geo-Fence Verification and QR Attendance Validator."""

from dataclasses import dataclass
from typing import Any, Dict, Optional, Tuple
import math
import time
import hashlib


@dataclass
class GeoLocationCoordinate:
    latitude: float
    longitude: float


class GeoFenceAttendanceValidator:
    """Validates student mobile check-ins within designated lecture hall radius."""

    EARTH_RADIUS_METERS = 6371000.0

    @classmethod
    def haversine_distance_meters(cls, coord1: GeoLocationCoordinate, coord2: GeoLocationCoordinate) -> float:
        """Haversine formula for spherical surface distance."""
        phi1 = math.radians(coord1.latitude)
        phi2 = math.radians(coord2.latitude)
        delta_phi = math.radians(coord2.latitude - coord1.latitude)
        delta_lambda = math.radians(coord2.longitude - coord1.longitude)

        a = math.sin(delta_phi / 2.0) ** 2 + math.cos(phi1) * math.cos(phi2) * (math.sin(delta_lambda / 2.0) ** 2)
        c = 2.0 * math.atan2(math.sqrt(a), math.sqrt(1.0 - a))
        return cls.EARTH_RADIUS_METERS * c

    @classmethod
    def validate_attendance_checkin(
        cls,
        classroom_location: GeoLocationCoordinate,
        student_location: GeoLocationCoordinate,
        max_allowed_radius_meters: float = 50.0,
    ) -> Tuple[bool, float]:
        dist = cls.haversine_distance_meters(classroom_location, student_location)
        is_inside = dist <= max_allowed_radius_meters
        return is_inside, round(dist, 1)

    @classmethod
    def generate_dynamic_qr_token(cls, session_id: str, secret_key: str = "lms_attendance_salt") -> str:
        """Generates rotating 30-second time-based attendance QR token."""
        time_slot = int(time.time()) // 30
        token_str = f"{session_id}:{time_slot}:{secret_key}"
        return hashlib.sha256(token_str.encode("utf-8")).hexdigest()[:16]
