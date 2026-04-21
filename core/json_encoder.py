"""Custom JSON Serialization and Type Codecs for Enterprise Domain Objects."""

from datetime import date, datetime, time
from decimal import Decimal
from enum import Enum
import json
import uuid
from typing import Any, Optional

class LMSJSONEncoder(json.JSONEncoder):
    def default(self, obj: Any) -> Any:
        if isinstance(obj, (datetime, date, time)):
            return obj.isoformat()
        if isinstance(obj, Decimal):
            return float(obj)
        if isinstance(obj, uuid.UUID):
            return str(obj)
        if isinstance(obj, Enum):
            return obj.value
        if hasattr(obj, "to_dict") and callable(obj.to_dict):
            return obj.to_dict()
        if hasattr(obj, "__dict__"):
            return {k: v for k, v in obj.__dict__.items() if not k.startswith("_")}
        return super().default(obj)

def json_dumps(data: Any, indent: Optional[int] = None) -> str:
    return json.dumps(data, cls=LMSJSONEncoder, indent=indent)

def json_loads(json_str: str) -> Any:
    return json.loads(json_str)
