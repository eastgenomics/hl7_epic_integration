import send_message
from hl7 import sending


def test_send_message_queues_message(tmp_path, monkeypatch):
    order = tmp_path / "order.txt"
    order.write_text(
        "MSH|^~\\&|Epic|CUH|G|218|20261216||ORM^O01|C1|T|2.5.1\n"
        "PID|1||123\nORC|NW|ORD1\nOBR|1|ORD1\n"
    )
    result = tmp_path / "result.txt"
    result.write_text("OBX|1|ST|X||Y\n")
    outbox = tmp_path / "outbox"
    monkeypatch.setitem(send_message.CONFIG, "outbox_dir", str(outbox))

    send_message.main(order, result, test=False)

    queued = list(outbox.iterdir())
    assert len(queued) == 1
    message = queued[0].read_bytes().decode()
    control_id = sending.get_control_id(message)
    assert queued[0].name.endswith(f"_{control_id}.hl7")
    segments = message.rstrip("\r").split("\r")
    assert segments[1:3] == ["PID|1||123", "ORC|RE|ORD1"]
    obr_fields = segments[3].split("|")
    assert obr_fields[:3] == ["OBR", "1", "ORD1"]
    # OBR-22 set to the time the message was built
    assert obr_fields[22] == segments[0].split("|")[6]
    assert segments[4] == "OBX|1|ST|X||Y"


def test_send_message_test_mode_does_not_queue(tmp_path, monkeypatch, capsys):
    order = tmp_path / "order.txt"
    order.write_text("PID|1\nORC|NW\nOBR|1\n")
    result = tmp_path / "result.txt"
    result.write_text("OBX|1\n")
    outbox = tmp_path / "outbox"
    monkeypatch.setitem(send_message.CONFIG, "outbox_dir", str(outbox))

    send_message.main(order, result, test=True)

    assert not outbox.exists()
    assert "ORC|RE" in capsys.readouterr().out
