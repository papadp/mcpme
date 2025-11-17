from dataclasses import dataclass
from datetime import datetime
from typing import Any, Dict
import uuid


@dataclass
class Client:
    id: uuid.UUID
    created_at: datetime

    @staticmethod
    def new() -> "Client":
        """Factory for creating a new client object (before inserting into DB)."""
        return Client(
            id=uuid.uuid4(),
            created_at=datetime.utcnow(),
        )

    # ---------- Serialization ----------

    def to_dict(self) -> Dict[str, Any]:
        """Serialize to a JSON-friendly dict."""
        return {
            "id": str(self.id),
            "created_at": self.created_at.isoformat(),
        }

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "Client":
        """Deserialize from a dict (e.g. JSON payload)."""
        return cls(
            id=uuid.UUID(data["id"]),
            created_at=datetime.fromisoformat(data["created_at"]),
        )

    # ---------- DB helpers ----------

    @classmethod
    def from_row(cls, row: Dict[str, Any]) -> "Client":
        """
        Build from a DB row (e.g. asyncpg record or dict-like object).
        Assumes row keys match column names: id, name, created_at.
        """
        return cls(
            id=row["id"] if isinstance(row["id"], uuid.UUID) else uuid.UUID(str(row["id"])),
            created_at=row["created_at"],
        )

    def to_db_params(self) -> Dict[str, Any]:
        """
        Parameters ready for INSERT/UPDATE statements.
        (Keeps native UUID & datetime types for PostgreSQL drivers.)
        """
        return {
            "id": self.id,
            "created_at": self.created_at,
        }