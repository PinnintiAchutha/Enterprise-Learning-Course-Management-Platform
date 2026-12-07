"""Multi-Tenant Isolation and Institutional Context Dispatcher."""

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional
import threading


@dataclass
class TenantContextRecord:
    """Institutional tenant metadata."""
    tenant_id: str
    institution_name: str
    custom_domain: Optional[str] = None
    feature_flags: Dict[str, bool] = field(default_factory=dict)
    active_theme: str = "dark"
    max_active_users: int = 10000


class TenantContextManager:
    """Thread-local tenant context manager for multi-institutional hosting."""

    _thread_local = threading.local()

    @classmethod
    def set_current_tenant(cls, tenant: TenantContextRecord):
        """Bind active institutional tenant to current execution thread."""
        cls._thread_local.current_tenant = tenant

    @classmethod
    def get_current_tenant(cls) -> Optional[TenantContextRecord]:
        """Retrieve tenant for active request thread."""
        return getattr(cls._thread_local, "current_tenant", None)

    @classmethod
    def clear_context(cls):
        """Reset thread context."""
        if hasattr(cls._thread_local, "current_tenant"):
            del cls._thread_local.current_tenant
