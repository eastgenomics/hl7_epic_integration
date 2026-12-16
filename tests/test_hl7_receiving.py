import asyncio

import pytest
from fastapi.testclient import TestClient

import hl7_receiving
from hl7 import mllp


@pytest.fixture(autouse=True)
def response_dir(tmp_path, monkeypatch):
    monkeypatch.setattr(hl7_receiving, "RESPONSE_DIR", tmp_path)
    return tmp_path


def get_ack_code(ack: str) -> str:
    msa = next(segment for segment in ack.split("\r") if segment.startswith("MSA"))
    return msa.split("|")[1]


def test_process_message_valid(order_message, response_dir):
    ack = hl7_receiving.process_message(mllp.wrap_with_mllp(order_message))

    assert get_ack_code(ack) == "AA"
    assert len(list(response_dir.iterdir())) == 1


def test_process_message_missing_segments():
    ack = hl7_receiving.process_message(
        b"MSH|^~\\&|Epic|CUH|Genomics|218|||ORM^O01|C1|T|2.5.1\rPID|1"
    )

    assert get_ack_code(ack) == "AE"


def test_process_message_unparseable_gets_rejected(response_dir):
    # used to crash before an ACK could be sent
    ack = hl7_receiving.process_message(b"\x0bnot a HL7 message\x1c\r")

    assert get_ack_code(ack) == "AR"
    assert [f.name for f in response_dir.iterdir()] == ["NO_DATETIME_NO_SAMPLE_ID_.txt"]


async def send_and_read_acks(payloads: list, nb_acks: int) -> list:
    server = await asyncio.start_server(
        hl7_receiving.handle_tcp_connection, host="127.0.0.1", port=0
    )
    port = server.sockets[0].getsockname()[1]

    reader, writer = await asyncio.open_connection("127.0.0.1", port)

    try:
        for payload in payloads:
            writer.write(payload)
            await writer.drain()
            await asyncio.sleep(0.05)

        return [
            mllp.remove_mllp_framing(
                await asyncio.wait_for(reader.readuntil(mllp.MLLP_END), 5)
            )
            for _ in range(nb_acks)
        ]
    finally:
        writer.close()
        server.close()


def test_tcp_two_messages_in_one_packet(order_message):
    message = mllp.wrap_with_mllp(order_message)
    acks = asyncio.run(send_and_read_acks([message + message], 2))

    assert [get_ack_code(ack) for ack in acks] == ["AA", "AA"]


def test_tcp_message_split_over_packets(order_message):
    message = mllp.wrap_with_mllp(order_message)
    acks = asyncio.run(send_and_read_acks([message[:20], message[20:]], 1))

    assert get_ack_code(acks[0]) == "AA"


def test_tcp_bad_message_does_not_close_connection(order_message):
    acks = asyncio.run(
        send_and_read_acks(
            [b"\x0bgarbage\x1c\r", mllp.wrap_with_mllp(order_message)], 2
        )
    )

    assert [get_ack_code(ack) for ack in acks] == ["AR", "AA"]


def test_status_endpoint_running(monkeypatch):
    monkeypatch.setattr(hl7_receiving, "TCP_PORT", 0)

    with TestClient(hl7_receiving.app) as client:
        response = client.get("/")

    assert response.status_code == 200


def test_status_endpoint_tcp_server_failed(monkeypatch):
    async def failing_server():
        raise OSError("address already in use")

    monkeypatch.setattr(hl7_receiving, "start_tcp_server", failing_server)

    with TestClient(hl7_receiving.app) as client:
        response = client.get("/")

    assert response.status_code == 503


def test_startup_fails_if_response_dir_not_writable(response_dir, monkeypatch):
    monkeypatch.setattr(hl7_receiving, "TCP_PORT", 0)
    response_dir.chmod(0o500)

    try:
        with pytest.raises(PermissionError, match="isn't writable"):
            with TestClient(hl7_receiving.app):
                pass
    finally:
        response_dir.chmod(0o700)
