"""SQLite relational storage backend implemented with PonyORM."""

import os
import time
from typing import Any
from pony.orm import (
    Database,
    Optional,
    PrimaryKey,
    Required,
    db_session,
    select,
)
from src.constants import ONE_VALUE, REPORT_TIME_WINDOW_SEC, ZERO_VALUE
from src.storage.base import BaseStorage


def build_entities(db: Database) -> None:
    """Defines relational entities matching ER diagram."""

    class Session(db.Entity):
        _table_ = "session"
        uid = PrimaryKey(int, auto=False)
        created = Required(int)

    class Instruction(db.Entity):
        _table_ = "instruction"
        uid = PrimaryKey(int, auto=False)
        created = Required(int)
        payload = Required(str)
        session = Required(int)
        description = Optional(str, default="")
        tags = Optional(str, default="")

    class Response(db.Entity):
        _table_ = "response"
        uid = PrimaryKey(int, auto=False)
        created = Required(int)
        output = Optional(str, default="")
        stage = Required(str)
        error = Optional(str, default="")
        instruction = Required(int)
        cache_hit = Required(int, default=0)


def _serialize_instruction(item: Any) -> dict[str, Any]:
    """Converts Instruction ORM entity into dictionary."""
    return {
        "uid": item.uid,
        "created": item.created,
        "payload": item.payload,
        "session": item.session,
        "description": item.description,
        "tags": item.tags,
    }


def _serialize_response(item: Any) -> dict[str, Any]:
    """Converts Response ORM entity into dictionary."""
    return {
        "uid": item.uid,
        "created": item.created,
        "output": item.output,
        "stage": item.stage,
        "error": item.error,
        "instruction": item.instruction,
        "cache_hit": item.cache_hit,
    }


class PonyOrmStorage(BaseStorage):
    """PonyORM SQLite implementation of the data layer."""

    def __init__(self, db_path: str = ".test_orm.db"):
        """Initializes database binding and mapping."""
        self.db = Database()
        build_entities(self.db)
        resolved = (
            db_path if db_path == ":memory:" else os.path.abspath(db_path)
        )
        self.db.bind(provider="sqlite", filename=resolved, create_db=True)
        self.db.generate_mapping(create_tables=True)

    @db_session
    def session_submit(self, uid: int, data: dict[str, Any]) -> dict[str, Any]:
        """Creates or updates session row in SQLite."""
        session_cls = getattr(self.db, "Session")
        created = data.get("created", int(time.time()))
        existing = session_cls.get(uid=uid)
        if existing:
            existing.created = created
            return {"uid": existing.uid, "created": existing.created}
        item = session_cls(uid=uid, created=created)
        return {"uid": item.uid, "created": item.created}

    @db_session
    def session_pop(self, uid: int) -> bool:
        """Deletes session row."""
        item = getattr(self.db, "Session").get(uid=uid)
        if item:
            item.delete()
            return True
        return False

    @db_session
    def session_search(self, filters: dict[str, Any]) -> list[dict[str, Any]]:
        """Queries session rows."""
        session_cls = getattr(self.db, "Session")
        results = []
        for row in select(s for s in session_cls):
            record = {"uid": row.uid, "created": row.created}
            if all(record.get(k) == v for k, v in filters.items()):
                results.append(record)
        return results

    @db_session
    def session_adjust(self, data: dict[str, Any]) -> dict[str, Any] | None:
        """Adjusts session attributes."""
        uid = data.get("uid")
        if uid is None:
            return None
        item = getattr(self.db, "Session").get(uid=uid)
        if not item:
            return None
        if "created" in data:
            item.created = data["created"]
        return {"uid": item.uid, "created": item.created}

    @db_session
    def instruction_submit(
        self, uid: int, data: dict[str, Any]
    ) -> dict[str, Any]:
        """Saves instruction entity in DB without executing it."""
        inst_cls = getattr(self.db, "Instruction")
        created = data.get("created", int(time.time()))
        attrs = {
            "created": created,
            "payload": data.get("payload", ""),
            "session": data.get("session", ZERO_VALUE),
            "description": data.get("description", ""),
            "tags": data.get("tags", ""),
        }
        existing = inst_cls.get(uid=uid)
        if existing:
            for key, val in attrs.items():
                setattr(existing, key, val)
            return _serialize_instruction(existing)
        item = inst_cls(uid=uid, **attrs)
        return _serialize_instruction(item)

    @db_session
    def instruction_pop(self, uid: int) -> bool:
        """Removes instruction row."""
        item = getattr(self.db, "Instruction").get(uid=uid)
        if item:
            item.delete()
            return True
        return False

    @db_session
    def instruction_search(
        self, session_id: int, filters: dict[str, Any]
    ) -> list[dict[str, Any]]:
        """Finds instructions by session relation."""
        inst_cls = getattr(self.db, "Instruction")
        items = select(i for i in inst_cls if i.session == session_id)
        out = []
        for row in items:
            record = _serialize_instruction(row)
            if all(record.get(k) == v for k, v in filters.items()):
                out.append(record)
        return out

    @db_session
    def instruction_adjust(
        self, data: dict[str, Any]
    ) -> dict[str, Any] | None:
        """Updates instruction attributes."""
        uid = data.get("uid")
        if uid is None:
            return None
        item = getattr(self.db, "Instruction").get(uid=uid)
        if not item:
            return None
        for key in ("payload", "description", "tags"):
            if key in data:
                setattr(item, key, data[key])
        return _serialize_instruction(item)

    @db_session
    def response_search(
        self, instruction_id: int, filters: dict[str, Any]
    ) -> list[dict[str, Any]]:
        """Finds responses linked to instruction."""
        resp_cls = getattr(self.db, "Response")
        items = select(r for r in resp_cls if r.instruction == instruction_id)
        out = []
        for row in items:
            record = _serialize_response(row)
            if all(record.get(k) == v for k, v in filters.items()):
                out.append(record)
        return out

    @db_session
    def report_search(self) -> list[dict[str, Any]]:
        """Evaluates relational query formula 2 using SQL join."""
        cutoff = int(time.time()) - REPORT_TIME_WINDOW_SEC
        inst_cls = getattr(self.db, "Instruction")
        resp_cls = getattr(self.db, "Response")
        records = select(
            (i.description, r.cache_hit)
            for i in inst_cls
            for r in resp_cls
            if i.uid == r.instruction and r.created > cutoff and r.stage != ""
        )
        return [
            {"description": desc, "cache_hit": hit} for desc, hit in records
        ]

    @db_session
    def fetch_instructions_after(
        self, last_update: int
    ) -> list[dict[str, Any]]:
        """Fetches instructions where created > last_update."""
        inst_cls = getattr(self.db, "Instruction")
        items = select(i for i in inst_cls if i.created > last_update).order_by(
            inst_cls.created
        )
        return [_serialize_instruction(row) for row in items]

    @db_session
    def save_response(self, data: dict[str, Any]) -> dict[str, Any]:
        """Creates a new Response entity with generated uid."""
        resp_cls = getattr(self.db, "Response")
        existing_uids = [r.uid for r in select(r for r in resp_cls)]
        next_uid = (
            max(existing_uids) + ONE_VALUE if existing_uids else ONE_VALUE
        )
        item = resp_cls(
            uid=data.get("uid", next_uid),
            created=data.get("created", int(time.time())),
            output=data.get("output", ""),
            stage=data.get("stage", ""),
            error=data.get("error", ""),
            instruction=data["instruction"],
            cache_hit=data.get("cache_hit", ZERO_VALUE),
        )
        return _serialize_response(item)
