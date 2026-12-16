import asyncio
import logging

import pytest
from fastapi.testclient import TestClient

import hl7_sending
from hl7 import mllp, sending


def make_message(control_id: str) -> str:
    return "\r".join(
        [
            f"MSH|^~\\&|Genomics|218|Epic|Results|20261216120000||ORU^R01|{control_id}|T|2.5.1",
            "PID|1||12345",
            "OBX|1|ST|X||Y",
        ]
    ) + "\r"


def make_ack(code: str, control_id: str) -> bytes:
    return mllp.wrap_with_mllp(
        f"MSH|^~\\&|Epic|Results|Genomics|218|20261216120001||ACK|A1|T|2.5.1\r"
        f"MSA|{code}|{control_id}|some text"
    )


class FakeEpic:
    """TCP server acting as Epic. `behaviours` is a list of what to do for
    each message received, in order: "AA", "AE", "close" (close the
    connection without ACK), "silent" (no ACK) or "wrong_id" (ACK for
    another message). Defaults to "AA" once the list is used up."""

    def __init__(self, behaviours=None):
        self.behaviours = list(behaviours or [])
        self.received = []
        self.connections = 0

    async def handle(self, reader, writer):
        self.connections += 1

        try:
            while True:
                data = await reader.readuntil(mllp.MLLP_END)
                message = mllp.remove_mllp_framing(data)
                self.received.append(message)
                control_id = sending.get_control_id(message)
                behaviour = self.behaviours.pop(0) if self.behaviours else "AA"

                if behaviour == "close":
                    break
                if behaviour == "silent":
                    continue
                if behaviour == "wrong_id":
                    control_id = "OTHER"
                    behaviour = "AA"

                writer.write(make_ack(behaviour, control_id))
                await writer.drain()
        except (asyncio.IncompleteReadError, ConnectionError):
            pass
        finally:
            writer.close()

    async def start(self):
        self.server = await asyncio.start_server(self.handle, "127.0.0.1", 0)
        return self.server.sockets[0].getsockname()[1]


@pytest.fixture(autouse=True)
def dirs(tmp_path, monkeypatch):
    dirs = {name: tmp_path / name for name in ("outbox", "sent", "failed")}
    monkeypatch.setattr(hl7_sending, "OUTBOX_DIR", dirs["outbox"])
    monkeypatch.setattr(hl7_sending, "SENT_DIR", dirs["sent"])
    monkeypatch.setattr(hl7_sending, "FAILED_DIR", dirs["failed"])
    monkeypatch.setattr(hl7_sending, "POLL_INTERVAL", 0.05)
    monkeypatch.setattr(hl7_sending, "RECONNECT_DELAY", 0.05)
    monkeypatch.setattr(hl7_sending, "ACK_TIMEOUT", 0.5)
    return dirs


def names(directory):
    if not directory.exists():
        return []
    return sorted(f.name for f in directory.iterdir())


async def run_sender_until(fake_epic, monkeypatch, condition, timeout=5):
    port = await fake_epic.start()
    monkeypatch.setattr(hl7_sending, "EPIC_HOST", "127.0.0.1")
    monkeypatch.setattr(hl7_sending, "EPIC_PORT", port)
    task = asyncio.create_task(hl7_sending.run_sender())

    deadline = asyncio.get_running_loop().time() + timeout

    try:
        while not condition():
            assert asyncio.get_running_loop().time() < deadline, "timed out"
            await asyncio.sleep(0.02)
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        fake_epic.server.close()


def test_get_control_id():
    assert sending.get_control_id(make_message("C1")) == "C1"
    assert sending.get_control_id("PID|1") is None
    assert sending.get_control_id("MSH|^~\\&|a|b|c|d|e||ORU") is None


def test_parse_ack():
    ack = mllp.remove_mllp_framing(make_ack("AE", "C1"))

    assert sending.parse_ack(ack) == ("AE", "C1", "some text")
    assert sending.parse_ack("MSH|") == ("", "", "")


def test_queue_message_keeps_carriage_returns(dirs):
    queued = sending.queue_message(make_message("C1"), dirs["outbox"], "msg")

    assert queued.name == "msg.hl7"
    assert queued.read_bytes() == make_message("C1").encode()
    # no temporary file left behind
    assert names(dirs["outbox"]) == ["msg.hl7"]


def test_messages_sent_in_order_over_one_connection(dirs, monkeypatch):
    for i in range(3):
        sending.queue_message(make_message(f"C{i}"), dirs["outbox"], f"msg{i}")

    epic = FakeEpic()
    asyncio.run(
        run_sender_until(epic, monkeypatch, lambda: len(names(dirs["sent"])) == 3)
    )

    assert [sending.get_control_id(m) for m in epic.received] == ["C0", "C1", "C2"]
    assert epic.connections == 1
    assert names(dirs["outbox"]) == []


def test_rejected_message_goes_to_failed_with_ack(dirs, monkeypatch):
    sending.queue_message(make_message("C1"), dirs["outbox"], "bad")
    sending.queue_message(make_message("C2"), dirs["outbox"], "good")

    epic = FakeEpic(["AE"])
    asyncio.run(
        run_sender_until(epic, monkeypatch, lambda: names(dirs["sent"]) == ["good.hl7"])
    )

    assert names(dirs["failed"]) == ["bad.ack", "bad.hl7"]
    assert "MSA|AE|C1" in (dirs["failed"] / "bad.ack").read_text()


@pytest.mark.parametrize("behaviour", ["close", "silent", "wrong_id"])
def test_message_resent_after_connection_problem(dirs, monkeypatch, behaviour):
    sending.queue_message(make_message("C1"), dirs["outbox"], "msg")

    epic = FakeEpic([behaviour])
    asyncio.run(
        run_sender_until(epic, monkeypatch, lambda: names(dirs["sent"]) == ["msg.hl7"])
    )

    # sent twice: once with the problem, once after reconnecting
    assert len(epic.received) == 2
    assert epic.connections == 2
    assert names(dirs["failed"]) == []


def test_epic_down_message_stays_in_outbox(dirs, monkeypatch):
    sending.queue_message(make_message("C1"), dirs["outbox"], "msg")
    monkeypatch.setattr(hl7_sending, "EPIC_HOST", "127.0.0.1")
    # nothing listens on port 1
    monkeypatch.setattr(hl7_sending, "EPIC_PORT", 1)

    async def run():
        task = asyncio.create_task(hl7_sending.run_sender())
        await asyncio.sleep(0.3)
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    asyncio.run(run())

    assert names(dirs["outbox"]) == ["msg.hl7"]


def test_message_without_control_id_not_sent(dirs, monkeypatch):
    sending.queue_message("PID|1\r", dirs["outbox"], "msg")

    epic = FakeEpic()
    asyncio.run(
        run_sender_until(epic, monkeypatch, lambda: names(dirs["failed"]) == ["msg.hl7"])
    )

    assert epic.received == []


def test_status_endpoint(monkeypatch):
    monkeypatch.setattr(hl7_sending, "EPIC_HOST", "127.0.0.1")
    monkeypatch.setattr(hl7_sending, "EPIC_PORT", 1)

    with TestClient(hl7_sending.app) as client:
        response = client.get("/")

    assert response.status_code == 200
    assert response.json()["queued_messages"] == 0


def test_missing_epic_config_fails_at_startup(monkeypatch):
    monkeypatch.setattr(hl7_sending, "EPIC_HOST", "")

    with pytest.raises(ValueError, match="epic_host"):
        with TestClient(hl7_sending.app):
            pass


@pytest.fixture(autouse=True)
def reset_unreadable_messages():
    hl7_sending.unreadable_messages.clear()


def test_unreadable_message_is_skipped_not_blocking(dirs, monkeypatch, caplog):
    # oldest first: the unreadable message would block the others
    unreadable = sending.queue_message(make_message("C1"), dirs["outbox"], "a_unreadable")
    sending.queue_message(make_message("C2"), dirs["outbox"], "b_readable")
    unreadable.chmod(0o000)

    epic = FakeEpic()
    try:
        asyncio.run(
            run_sender_until(
                epic, monkeypatch, lambda: names(dirs["sent"]) == ["b_readable.hl7"]
            )
        )
    finally:
        unreadable.chmod(0o644)

    assert [sending.get_control_id(m) for m in epic.received] == ["C2"]
    assert names(dirs["outbox"]) == ["a_unreadable.hl7"]
    # reported as unreadable, not as a connection problem
    assert "Can't read" in caplog.text
    assert "Couldn't send message" not in caplog.text


def test_unreadable_message_logged_once_then_sent_when_readable(dirs, monkeypatch, caplog):
    caplog.set_level(logging.INFO)
    unreadable = sending.queue_message(make_message("C1"), dirs["outbox"], "msg")
    unreadable.chmod(0o000)

    async def run():
        port = await epic.start()
        monkeypatch.setattr(hl7_sending, "EPIC_HOST", "127.0.0.1")
        monkeypatch.setattr(hl7_sending, "EPIC_PORT", port)
        task = asyncio.create_task(hl7_sending.run_sender())

        # several checks of the outbox while the message can't be read
        await asyncio.sleep(0.3)
        unreadable.chmod(0o644)

        for _ in range(100):
            if names(dirs["sent"]) == ["msg.hl7"]:
                break
            await asyncio.sleep(0.02)

        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        epic.server.close()

    epic = FakeEpic()
    try:
        asyncio.run(run())
    finally:
        if unreadable.exists():
            unreadable.chmod(0o644)

    assert names(dirs["sent"]) == ["msg.hl7"]
    assert caplog.text.count("Can't read") == 1
    assert "can now be read" in caplog.text


def test_message_not_resent_if_it_cannot_be_moved(dirs, monkeypatch, caplog):
    sending.queue_message(make_message("C1"), dirs["outbox"], "msg")
    # sent directory exists but isn't writable
    dirs["sent"].mkdir()
    dirs["sent"].chmod(0o500)

    async def run():
        port = await epic.start()
        monkeypatch.setattr(hl7_sending, "EPIC_HOST", "127.0.0.1")
        monkeypatch.setattr(hl7_sending, "EPIC_PORT", port)
        task = asyncio.create_task(hl7_sending.run_sender())

        try:
            await asyncio.wait_for(asyncio.shield(task), 2)
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            epic.server.close()

    epic = FakeEpic()
    try:
        with pytest.raises(hl7_sending.MessageMoveError, match="isn't sent to Epic again"):
            asyncio.run(run())
    finally:
        dirs["sent"].chmod(0o700)

    # sent once, then the sender stopped instead of sending it again
    assert len(epic.received) == 1
    assert names(dirs["outbox"]) == ["msg.hl7"]


def test_startup_fails_if_outbox_not_writable(dirs, monkeypatch):
    monkeypatch.setattr(hl7_sending, "EPIC_HOST", "127.0.0.1")
    monkeypatch.setattr(hl7_sending, "EPIC_PORT", 1)
    dirs["outbox"].mkdir()
    dirs["outbox"].chmod(0o500)

    try:
        with pytest.raises(PermissionError, match="outbox isn't writable"):
            with TestClient(hl7_sending.app):
                pass
    finally:
        dirs["outbox"].chmod(0o700)


def test_startup_fails_if_directory_cannot_be_created(dirs, monkeypatch, tmp_path):
    monkeypatch.setattr(hl7_sending, "EPIC_HOST", "127.0.0.1")
    monkeypatch.setattr(hl7_sending, "EPIC_PORT", 1)
    locked = tmp_path / "locked"
    locked.mkdir()
    locked.chmod(0o500)
    monkeypatch.setattr(hl7_sending, "SENT_DIR", locked / "sent")

    try:
        with pytest.raises(PermissionError, match="Can't create"):
            with TestClient(hl7_sending.app):
                pass
    finally:
        locked.chmod(0o700)
