from dataclasses import dataclass
from datetime import datetime
from typing import Any, Dict
import uuid


@dataclass
class ApiKey:
    id: uuid.UUID
    key: str
    auth_key: str
    client_id: uuid.UUID
    created_at: datetime

    @staticmethod
    def new(key: str, auth_key: str, client_id: uuid.UUID) -> "ApiKey":
        """Factory for creating a new API key (before inserting into DB)."""
        return ApiKey(
            id=uuid.uuid4(),
            key=key,
            auth_key=auth_key,
            client_id=client_id,
            created_at=datetime.utcnow(),
        )

    # ---------- Serialization ----------

    def to_dict(self) -> Dict[str, Any]:
        """Serialize to a JSON-friendly dict."""
        return {
            "id": str(self.id),
            "key": self.key,
            "auth_key": self.auth_key,
            "client_id": str(self.client_id),
            "created_at": self.created_at.isoformat(),
        }

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "ApiKey":
        """Deserialize from a dict (e.g. JSON payload)."""
        return cls(
            id=uuid.UUID(data["id"]),
            key=data["key"],
            auth_key=data["auth_key"],
            client_id=uuid.UUID(data["client_id"]),
            created_at=datetime.fromisoformat(data["created_at"]),
        )

    # ---------- DB helpers ----------

    @classmethod
    def from_row(cls, row: Dict[str, Any]) -> "ApiKey":
        """
        Build from a DB row.
        Assumes row keys match column names: id, key, auth_key, client_id, created_at.
        """
        id_val = row["id"]
        client_id_val = row["client_id"]

        return cls(
            id=id_val if isinstance(id_val, uuid.UUID) else uuid.UUID(str(id_val)),
            key=row["key"],
            auth_key=row["auth_key"],
            client_id=(
                client_id_val
                if isinstance(client_id_val, uuid.UUID)
                else uuid.UUID(str(client_id_val))
            ),
            created_at=row["created_at"],
        )

    def to_db_params(self) -> Dict[str, Any]:
        """
        Parameters ready for INSERT/UPDATE statements.
        Keeps native UUID & datetime types for PostgreSQL drivers.
        """
        return {
            "id": self.id,
            "key": self.key,
            "auth_key": self.auth_key,
            "client_id": self.client_id,
            "created_at": self.created_at,
        }