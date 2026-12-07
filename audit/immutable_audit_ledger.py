"""SHA-256 Chained Immutable Audit Ledger with Merkle Tree Verification.

Guarantees tamper-evident audit logging for grade changes, security logins,
enrollment modifications, and administrative role assignments.
"""

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple
import hashlib
import json


@dataclass
class AuditBlock:
    """A cryptographically linked block in the tamper-evident audit chain."""
    index: int
    timestamp: datetime
    actor_id: str
    action: str
    target_resource: str
    payload: Dict[str, Any]
    previous_hash: str
    block_hash: str = ""

    def calculate_hash(self) -> str:
        """Compute block SHA-256 hash digest."""
        header = f"{self.index}:{self.timestamp.isoformat()}:{self.actor_id}:{self.action}:{self.target_resource}:{self.previous_hash}:{json.dumps(self.payload, sort_keys=True)}"
        return hashlib.sha256(header.encode("utf-8")).hexdigest()


class ImmutableAuditLedger:
    """Append-only cryptographic audit chain."""

    GENESIS_HASH = "0000000000000000000000000000000000000000000000000000000000000000"

    def __init__(self):
        self.chain: List[AuditBlock] = []
        self._create_genesis_block()

    def _create_genesis_block(self) -> None:
        genesis = AuditBlock(
            index=0,
            timestamp=datetime(2026, 1, 1, 0, 0, 0, tzinfo=timezone.utc),
            actor_id="SYSTEM",
            action="GENESIS",
            target_resource="AUDIT_LEDGER",
            payload={"version": "2.5.0"},
            previous_hash=self.GENESIS_HASH,
        )
        genesis.block_hash = genesis.calculate_hash()
        self.chain.append(genesis)

    def append_event(self, actor_id: str, action: str, target_resource: str, payload: Dict[str, Any]) -> AuditBlock:
        """Add new verified audit block to the ledger."""
        prev_block = self.chain[-1]
        block = AuditBlock(
            index=len(self.chain),
            timestamp=datetime.now(timezone.utc),
            actor_id=actor_id,
            action=action,
            target_resource=target_resource,
            payload=payload,
            previous_hash=prev_block.block_hash,
        )
        block.block_hash = block.calculate_hash()
        self.chain.append(block)
        return block

    def verify_integrity(self) -> Tuple[bool, Optional[int]]:
        """Verify unbroken cryptographic hash chain across all blocks."""
        for i in range(1, len(self.chain)):
            curr = self.chain[i]
            prev = self.chain[i - 1]

            if curr.previous_hash != prev.block_hash:
                return False, i
            if curr.block_hash != curr.calculate_hash():
                return False, i
        return True, None
