"""SCORM 1.2 and SCORM 2004 Run-Time Environment (RTE) Communication Controller."""

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple
import json
from scorm.cmi_data_model import CMIDataModelTree, SCORMVersion, SCORMErrorCode

@dataclass
class SCORMClientRequest:
    """Payload sent from SCORM client JavaScript adapter to backend."""
    session_id: str
    method: str  # Initialize, Terminate, GetValue, SetValue, Commit, GetLastError, GetErrorString, GetDiagnostic
    element: Optional[str] = None
    value: Optional[str] = None

@dataclass
class SCORMClientResponse:
    """Response returned to client SCORM adapter."""
    result: str
    error_code: str
    diagnostic: str = ""

class SCORMRuntimeEnvironmentController:
    """Manages HTTP/WebSocket requests from the browser SCORM API adapter."""

    def __init__(self):
        self._active_trees: Dict[str, CMIDataModelTree] = {}
        self._dirty_sessions: set[str] = set()

    def register_session(self, session_id: str, tree: CMIDataModelTree) -> None:
        """Register an active CMI tree in the RTE pool."""
        self._active_trees[session_id] = tree

    def get_session(self, session_id: str) -> Optional[CMIDataModelTree]:
        """Lookup active CMI session."""
        return self._active_trees.get(session_id)

    def handle_request(self, req: SCORMClientRequest) -> SCORMClientResponse:
        """Dispatch incoming SCORM API method call to target CMI tree."""
        tree = self._active_trees.get(req.session_id)
        if not tree and req.method not in ("Initialize", "LMSInitialize"):
            return SCORMClientResponse("false", str(SCORMErrorCode.RETRIEVE_DATA_BEFORE_INITIALIZATION.value), "No active session")

        method = req.method.replace("LMS", "")  # Normalize SCORM 1.2 vs 2004 naming

        if method == "Initialize":
            if not tree:
                tree = CMIDataModelTree(SCORMVersion.SCORM_2004_4TH)
                self._active_trees[req.session_id] = tree
            res = tree.initialize(req.value or "")
            return SCORMClientResponse(res, tree.get_last_error(), tree.get_diagnostic(tree.get_last_error()))

        elif method == "Terminate" or method == "Finish":
            if not tree:
                return SCORMClientResponse("false", str(SCORMErrorCode.TERMINATION_BEFORE_INITIALIZATION.value), "Session not found")
            res = tree.terminate(req.value or "")
            self._dirty_sessions.add(req.session_id)
            return SCORMClientResponse(res, tree.get_last_error(), tree.get_diagnostic(tree.get_last_error()))

        elif method == "GetValue":
            if not tree:
                return SCORMClientResponse("", str(SCORMErrorCode.RETRIEVE_DATA_BEFORE_INITIALIZATION.value), "Session not found")
            val = tree.get_value(req.element or "")
            return SCORMClientResponse(val, tree.get_last_error(), tree.get_diagnostic(tree.get_last_error()))

        elif method == "SetValue":
            if not tree:
                return SCORMClientResponse("false", str(SCORMErrorCode.STORE_DATA_BEFORE_INITIALIZATION.value), "Session not found")
            res = tree.set_value(req.element or "", req.value or "")
            if res == "true":
                self._dirty_sessions.add(req.session_id)
            return SCORMClientResponse(res, tree.get_last_error(), tree.get_diagnostic(tree.get_last_error()))

        elif method == "Commit":
            if not tree:
                return SCORMClientResponse("false", str(SCORMErrorCode.COMMIT_BEFORE_INITIALIZATION.value), "Session not found")
            res = tree.commit(req.value or "")
            self._dirty_sessions.discard(req.session_id)
            return SCORMClientResponse(res, tree.get_last_error(), tree.get_diagnostic(tree.get_last_error()))

        elif method == "GetLastError":
            err = tree.get_last_error() if tree else "0"
            return SCORMClientResponse(err, err)

        elif method == "GetErrorString":
            err_str = tree.get_error_string(req.element or "0") if tree else "No Error"
            return SCORMClientResponse(err_str, "0")

        elif method == "GetDiagnostic":
            diag = tree.get_diagnostic(req.element or "0") if tree else "None"
            return SCORMClientResponse(diag, "0")

        return SCORMClientResponse("false", str(SCORMErrorCode.GENERAL_ARGUMENT_ERROR.value), f"Unknown method: {req.method}")

    def is_dirty(self, session_id: str) -> bool:
        """Check if session has uncommitted pending state changes."""
        return session_id in self._dirty_sessions
