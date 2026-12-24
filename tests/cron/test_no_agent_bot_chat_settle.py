"""A no_agent inline Bot Chat send must book its settle, not stay ``queued`` forever.

``no_agent`` runs deliver inline (never enqueued), so no drain terminalizes the receipt:
without a bounded wait on the owner's settle, ``executions.delivery_outcome`` stays
``queued`` even after the owner settled seconds later (chief-of-staff's two cos jobs,
Dec 13-19: every run). The first test is the invariant, red on base; the second pins
that a lapsed budget keeps the current queued handling (never resend, receipt retained).
"""

from pathlib import Path
from unittest.mock import Mock
import subprocess

from cron import scheduler_delivery as delivery
from bots import live_delivery as mailbox


class _FakeAuthority:
    """One admission per stable id; exact retries inspect the committed state."""

    def __init__(self):
        self.records = {}

    def publish(self, key, **changes):
        record = self.records[key]
        record.update(changes)
        with mailbox._locked(record["profile_home"]) as root:
            mailbox._write(root / f"{key}.json", record)

    def __call__(self, home, params):
        record = self.records.get(params["id"])
        if record is None:
            record = self.records[params["id"]] = dict(
                status="queued",
                delivery_id=params["id"],
                profile_home=str(Path(home).resolve()),
                session_id="local-bot",
                message=params["message"],
                admission_id="adm-" + params["id"][:8],
                reply="",
                error="",
                reason="",
            )
            with mailbox._locked(home) as root:
                mailbox._write(root / f"{params['id']}.json", record)
        elif record["message"] != params["message"]:
            raise ValueError("admission_conflict")
        return dict(record)


def _owner(home):
    return dict(
        profile_home=str(Path(home).resolve()),
        session_id="local-bot",
        canonical=True,
        lease_id="authority-1",
        live_session_id="local-bot",
    )


def _fixture(tmp_path, monkeypatch):
    monkeypatch.setenv("HERMES_HOME", str(tmp_path))
    monkeypatch.delenv("_HERMES_CRON_EXTERNAL_WORKER", raising=False)
    monkeypatch.setattr(
        mailbox, "find_canonical_live_owner", lambda home: _owner(tmp_path)
    )
    authority = _FakeAuthority()
    monkeypatch.setattr(mailbox, "authority_delivery", authority)
    monkeypatch.setattr(subprocess, "run", Mock(side_effect=AssertionError("CLI")))
    return authority


def test_no_agent_inline_send_waits_for_settle_before_booking(tmp_path, monkeypatch):
    """INVARIANT (red on base): a no_agent job whose owner settles within the budget must
    not book ``queued`` — the wait lands the settle on this run."""
    authority = _fixture(tmp_path, monkeypatch)

    def settle_during_wait(home, delivery_id, timeout, **kwargs):
        authority.publish(delivery_id, status="settled", reply="done")
        return mailbox.read_delivery_result(home, delivery_id)

    monkeypatch.setattr(mailbox, "await_delivery", settle_during_wait)
    job = dict(
        id="worklog",
        name="Worklog",
        execution_id="run-1",
        no_agent=True,
        deliver="bot-chat",
    )
    assert delivery._deliver_to_bot_chat(job, "payload", "") is None


def test_no_agent_settle_budget_lapse_keeps_queued_handling(tmp_path, monkeypatch):
    """A lapsed budget keeps the current handling: queued, never resend, receipt retained."""
    authority = _fixture(tmp_path, monkeypatch)

    def lapsed_wait(home, delivery_id, timeout, **kwargs):
        return mailbox.read_delivery_result(home, delivery_id)  # still queued

    monkeypatch.setattr(mailbox, "await_delivery", lapsed_wait)
    job = dict(
        id="worklog",
        name="Worklog",
        execution_id="run-2",
        no_agent=True,
        deliver="bot-chat",
    )
    result = delivery._deliver_to_bot_chat(job, "payload", "")
    assert result and "queued" in result and "do not resend" in result
    (key,) = authority.records
    record = mailbox.read_delivery_result(tmp_path, key)
    assert record and record["status"] == "queued"
