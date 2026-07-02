"""Granular Dynamic Role-Based Access Control (RBAC) Matrix Evaluator."""

from dataclasses import dataclass
from typing import Dict, List, Set


@dataclass
class PermissionDefinition:
    """Individual system permission descriptor."""
    codename: str
    category: str
    description: str


class RBACMatrixEngine:
    """Evaluates hierarchical permission inheritance and dynamic role assignments."""

    DEFAULT_PERMISSIONS = [
        PermissionDefinition("course:create", "CURRICULUM", "Ability to create new courses"),
        PermissionDefinition("course:edit", "CURRICULUM", "Ability to edit course metadata"),
        PermissionDefinition("course:publish", "CURRICULUM", "Ability to publish courses live"),
        PermissionDefinition("course:delete", "CURRICULUM", "Ability to delete courses"),
        PermissionDefinition("lesson:create", "CURRICULUM", "Ability to add curriculum lessons"),
        PermissionDefinition("lesson:view", "CURRICULUM", "Ability to read lesson content"),
        PermissionDefinition("quiz:create", "ASSESSMENT", "Ability to create quizzes and tests"),
        PermissionDefinition("quiz:take", "ASSESSMENT", "Ability to attempt quizzes"),
        PermissionDefinition("quiz:grade", "ASSESSMENT", "Ability to review and override quiz scores"),
        PermissionDefinition("assignment:submit", "GRADING", "Ability to upload assignment files"),
        PermissionDefinition("assignment:grade", "GRADING", "Ability to score rubric criteria"),
        PermissionDefinition("grade:view_own", "GRADING", "Ability to view personal gradebook"),
        PermissionDefinition("grade:view_all", "GRADING", "Ability to view class gradebook"),
        PermissionDefinition("certificate:issue", "CREDENTIAL", "Ability to issue official PDF diplomas"),
        PermissionDefinition("certificate:verify", "CREDENTIAL", "Ability to verify public certificates"),
        PermissionDefinition("user:manage", "ADMIN", "Ability to edit user accounts and roles"),
        PermissionDefinition("audit:read", "ADMIN", "Ability to inspect system audit logs"),
        PermissionDefinition("settings:edit", "ADMIN", "Ability to modify platform settings"),
        PermissionDefinition("attendance:record", "OPERATIONS", "Ability to take attendance"),
        PermissionDefinition("report:export", "ANALYTICS", "Ability to export institutional reports"),
    ]

    ROLE_HIERARCHY: Dict[str, Set[str]] = {
        "admin": {p.codename for p in DEFAULT_PERMISSIONS},
        "instructor": {
            "course:create", "course:edit", "lesson:create", "lesson:view",
            "quiz:create", "quiz:grade", "assignment:grade", "grade:view_all",
            "attendance:record", "certificate:verify", "report:export"
        },
        "student": {
            "lesson:view", "quiz:take", "assignment:submit", "grade:view_own",
            "certificate:verify"
        },
        "guest": {
            "certificate:verify"
        }
    }

    @classmethod
    def has_permission(cls, role_name: str, permission_codename: str) -> bool:
        """Check if role grants specified permission."""
        granted = cls.ROLE_HIERARCHY.get(role_name.lower(), set())
        return permission_codename in granted
