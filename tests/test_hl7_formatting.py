import pytest

from hl7 import hl7_formatting, mllp, receiving, utils


MSH_CONFIG = {
    "sending_application": "Genomics",
    "sending_facility": "218",
    "receiving_application": "Epic",
    "receiving_facility": "Results",
    "security": "374",
    "processing_id": "T",
    "version": "2.5.1",
}

ORDER_SEGMENTS = [
    "PID|1||12345^^^MRN||DOE^JOHN",
    "ORC|NW|ORD1||PLACER-SPEC1^EPC",
    "OBR|1|ORD1",
]

RESULT_SEGMENTS = ["OBX|1|ST|CODE^Test||Result"]


def test_create_msh_uses_config():
    fields = hl7_formatting.create_msh("20261216120000", MSH_CONFIG).split("|")

    assert fields[2:9] == [
        "Genomics",
        "218",
        "Epic",
        "Results",
        "20261216120000",
        "374",
        "ORU^R01",
    ]
    assert fields[10:12] == ["T", "2.5.1"]


def test_create_msh_unique_control_id():
    control_ids = {
        hl7_formatting.create_msh("20261216120000", MSH_CONFIG).split("|")[9]
        for _ in range(100)
    }

    assert len(control_ids) == 100
    assert all(len(control_id) <= 20 for control_id in control_ids)


def test_format_segment_changes_field():
    segments = hl7_formatting.format_segment(list(ORDER_SEGMENTS), "ORC", 1, "RE")

    assert segments[1] == "ORC|RE|ORD1||PLACER-SPEC1^EPC"


@pytest.mark.parametrize("nb_fields", [2, 22, 23])
def test_format_segment_short_segment_is_padded(nb_fields):
    # OBR with only nb_fields fields after the segment name
    segment = "|".join(["OBR"] + ["x"] * nb_fields)
    segments = hl7_formatting.format_segment([segment], "OBR", 22, "NEW")
    fields = segments[0].split("|")

    assert fields[22] == "NEW"
    assert fields[1] == "x"


def test_format_segment_missing_segment():
    with pytest.raises(ValueError, match="No ZZZ segment"):
        hl7_formatting.format_segment(list(ORDER_SEGMENTS), "ZZZ", 1, "RE")


def test_format_segment_duplicate_segment():
    with pytest.raises(ValueError, match="Multiple ORC"):
        hl7_formatting.format_segment(
            ORDER_SEGMENTS + ["ORC|NW|ORD2"], "ORC", 1, "RE"
        )


def test_build_new_message_is_valid_hl7():
    message = hl7_formatting.build_new_message(
        list(ORDER_SEGMENTS), list(RESULT_SEGMENTS), MSH_CONFIG
    )
    segments = message.rstrip("\r").split("\r")

    assert [segment[:3] for segment in segments] == [
        "MSH",
        "PID",
        "ORC",
        "OBR",
        "OBX",
    ]
    assert segments[2].startswith("ORC|RE|")
    # no MLLP framing, added when sending
    assert not message.startswith(mllp.MLLP_START.decode())

    parsed = receiving.parse_hl7_message(message)
    assert parsed is not None
    assert parsed.msh.msh_9.value == "ORU^R01"


def test_parse_hl7_file_and_grab_relevant_segments(tmp_path):
    order_file = tmp_path / "order.txt"
    order_file.write_text(
        "MSH|^~\\&|Epic\r\nPID|1\nORC|NW\n\nOBR|1\nNTE|1|note\n\n"
    )

    segments = utils.parse_hl7_file(order_file)

    assert segments == ["MSH|^~\\&|Epic", "PID|1", "ORC|NW", "OBR|1", "NTE|1|note"]
    assert utils.grab_relevant_segments(segments) == ["PID|1", "ORC|NW", "OBR|1"]
