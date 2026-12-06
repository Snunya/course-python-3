"""Model-based state machine tests for async worker and SQLite ORM."""

import os
import tempfile
import threading
import time
from http.server import ThreadingHTTPServer
from hypothesis import settings
from hypothesis import strategies as st
from hypothesis.stateful import RuleBasedStateMachine, initialize, rule
from pony.orm import db_session
from src.client import ApiClient
from src.constants import STAGE_DONE, STAGE_ERROR
from src.events import EventBroker
from src.server import ApiRequestHandler
from src.storage.orm_storage import PonyOrmStorage
from src.worker import BackgroundWorker

LOCAL_HOST = "127.0.0.1"
FREE_PORT = 0
MIN_UID = 1
MAX_UID = 8
FAST_POLL_MINUTES = 0.01
MAX_EXAMPLES_COUNT = 20
NON_EXISTENT_UID = 99999


class OrmHandler(ApiRequestHandler):
    """Handler bound to isolated test PonyORM storage."""


class OrmServerManager:
    """Manages test server instance lifecycle for MBT suite."""

    server = None
    port = None
    storage = None
    worker = None

    @classmethod
    def ensure_started(cls):
        """Starts threaded server once on OS assigned free port."""
        if cls.server is None:
            db_path = os.path.join(
                tempfile.gettempdir(), "practica3_mbt.sqlite"
            )
            cls.storage = PonyOrmStorage(db_path)
            OrmHandler.storage = cls.storage
            OrmHandler.broker = EventBroker()
            OrmHandler.stop_event = threading.Event()
            cls.worker = BackgroundWorker(
                storage=cls.storage,
                poll_interval_minutes=FAST_POLL_MINUTES,
                stop_event=OrmHandler.stop_event,
                broker=OrmHandler.broker,
            )
            cls.server = ThreadingHTTPServer(
                (LOCAL_HOST, FREE_PORT), OrmHandler
            )
            cls.server.daemon_threads = True
            cls.port = cls.server.server_address[1]
            thread = threading.Thread(
                target=cls.server.serve_forever, daemon=True
            )
            thread.start()


class OrmModelTest(RuleBasedStateMachine):
    """Hypothesis state machine testing async REST + worker + ORM."""

    @initialize()
    def setup_system(self):
        """Configures clean SQLite database and HTTP client."""
        OrmServerManager.ensure_started()
        self.storage = OrmServerManager.storage
        self.worker = OrmServerManager.worker
        self.worker.last_update = 0
        self._reset_database()

        base = f"http://{LOCAL_HOST}:{OrmServerManager.port}"
        self.client = ApiClient(base)
        self.sessions = set()
        self.instructions = {}

    def _reset_database(self):
        """Purges existing rows between state machine runs."""
        with db_session:
            self.storage.db.execute("DELETE FROM response")
            self.storage.db.execute("DELETE FROM instruction")
            self.storage.db.execute("DELETE FROM session")

    @rule(uid=st.integers(min_value=MIN_UID, max_value=MAX_UID))
    def create_session(self, uid):
        """Rule testing session submit PUT."""
        resp = self.client.session_submit(uid, {"created": int(time.time())})
        assert resp["uid"] == uid
        self.sessions.add(uid)

    @rule(uid=st.integers(min_value=MIN_UID, max_value=MAX_UID))
    def delete_session(self, uid):
        """Rule testing session pop DELETE."""
        deleted = self.client.session_pop(uid)
        if uid in self.sessions:
            assert deleted is True
            self.sessions.remove(uid)
        else:
            assert deleted is False

    @rule()
    def search_sessions(self):
        """Rule testing session search with and without filters."""
        all_items = self.client.session_search({})
        assert len(all_items) == len(self.sessions)
        empty = self.client.session_search({"uid": NON_EXISTENT_UID})
        assert empty == []

    @rule(uid=st.integers(min_value=MIN_UID, max_value=MAX_UID))
    def adjust_session(self, uid):
        """Rule testing session adjust POST."""
        res = self.client.session_adjust(
            {"uid": uid, "created": int(time.time())}
        )
        if uid in self.sessions:
            assert res["uid"] == uid
        else:
            assert res == {}

    @rule(
        uid=st.integers(min_value=MIN_UID, max_value=MAX_UID),
        session_id=st.integers(min_value=MIN_UID, max_value=MAX_UID),
        valid_file=st.booleans(),
    )
    def create_instruction(self, uid, session_id, valid_file):
        """Rule testing async instruction submit PUT."""
        payload = (
            "test_samples/sample1.docx" if valid_file else "missing.docx"
        )
        data = {
            "created": int(time.time()) + 1,
            "payload": payload,
            "session": session_id,
            "description": "mbt conversion",
            "tags": "mbt",
        }
        res = self.client.instruction_submit(uid, data)
        assert res["uid"] == uid
        self.instructions[uid] = valid_file

    @rule(uid=st.integers(min_value=MIN_UID, max_value=MAX_UID))
    def delete_instruction(self, uid):
        """Rule testing instruction pop DELETE."""
        deleted = self.client.instruction_pop(uid)
        if uid in self.instructions:
            assert deleted is True
            del self.instructions[uid]
        else:
            assert deleted is False

    @rule(session_id=st.integers(min_value=MIN_UID, max_value=MAX_UID))
    def search_instructions(self, session_id):
        """Rule testing instruction search GET."""
        items = self.client.instruction_search(session_id, {})
        assert isinstance(items, list)
        none_items = self.client.instruction_search(
            session_id, {"uid": NON_EXISTENT_UID}
        )
        assert none_items == []

    @rule(uid=st.integers(min_value=MIN_UID, max_value=MAX_UID))
    def adjust_instruction(self, uid):
        """Rule testing instruction adjust POST."""
        res = self.client.instruction_adjust(
            {"uid": uid, "description": "updated"}
        )
        if uid in self.instructions:
            assert res["description"] == "updated"
        else:
            assert res == {}

    @rule()
    def run_worker_step(self):
        """Rule executing one background worker UML cycle."""
        self.worker.run_once()

    @rule(instruction_id=st.integers(min_value=MIN_UID, max_value=MAX_UID))
    def search_responses(self, instruction_id):
        """Rule verifying responses produced by background worker."""
        items = self.client.response_search(instruction_id, {})
        assert all(r["stage"] in (STAGE_DONE, STAGE_ERROR) for r in items)
        filtered = self.client.response_search(
            instruction_id, {"uid": NON_EXISTENT_UID}
        )
        assert filtered == []

    @rule()
    def query_report(self):
        """Rule verifying relational SQL join report."""
        report = self.client.report_search()
        assert isinstance(report, list)


def test_orm_edge_branches():
    """Covers update, delete, and filter branches in PonyOrmStorage."""
    OrmServerManager.ensure_started()
    storage = OrmServerManager.storage
    storage.session_submit(100, {"created": 50})
    storage.session_submit(100, {"created": 55})
    assert storage.session_adjust({"uid": 100})["created"] == 55
    storage.instruction_submit(
        100, {"created": 50, "payload": "a.docx", "session": 100}
    )
    storage.instruction_submit(
        100, {"created": 60, "payload": "b.docx", "session": 100}
    )
    upd = storage.instruction_adjust({"uid": 100, "description": "ok"})
    assert upd["description"] == "ok"
    assert storage.instruction_adjust({"description": "no uid"}) is None
    assert len(storage.instruction_search(100, {"uid": 100})) == 1
    assert storage.instruction_search(100, {"uid": NON_EXISTENT_UID}) == []
    assert storage.instruction_pop(100) is True
    assert storage.instruction_pop(NON_EXISTENT_UID) is False


TestOrmApp = OrmModelTest.TestCase
TestOrmApp.settings = settings(max_examples=MAX_EXAMPLES_COUNT, deadline=None)
