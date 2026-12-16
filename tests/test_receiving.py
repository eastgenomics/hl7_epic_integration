from hl7 import receiving


def test_get_message_details_valid_message(order_message):
    message = receiving.parse_hl7_message(order_message)

    assert receiving.get_message_details(message) == (
        "20261216120000",
        "INSTR1-SPEC1",
        "ORM^O01",
    )


def test_get_message_details_unparseable_message_returns_three_values():
    assert receiving.get_message_details(None) == (
        "NO_DATETIME",
        "NO_SAMPLE_ID",
        "",
    )


def test_get_message_details_missing_fields():
    message = receiving.parse_hl7_message(
        "MSH|^~\\&|Epic|CUH|Genomics|218|||ORM^O01|C1|T|2.5.1\rPID|1"
    )

    assert receiving.get_message_details(message) == (
        "NO_DATETIME",
        "",
        "ORM^O01",
    )


def test_parse_hl7_message_garbage_returns_none():
    assert receiving.parse_hl7_message("not a HL7 message") is None


def test_validate_message(order_message):
    assert receiving.validate_message(
        receiving.parse_hl7_message(order_message)
    )
    assert not receiving.validate_message(None)
    assert not receiving.validate_message(
        receiving.parse_hl7_message(
            "MSH|^~\\&|Epic|CUH|Genomics|218|||ORM^O01|C1|T|2.5.1\rPID|1"
        )
    )


def test_save_message_does_not_overwrite(tmp_path, order_message):
    first = receiving.save_message(
        order_message, tmp_path, "20261216120000", "INSTR1-SPEC1", "ORM^O01"
    )
    second = receiving.save_message(
        order_message, tmp_path, "20261216120000", "INSTR1-SPEC1", "ORM^O01"
    )

    assert first.name == "20261216120000_INSTR1-SPEC1_ORM^O01.txt"
    assert second.name == "20261216120000_INSTR1-SPEC1_ORM^O01_1.txt"
    # segments are written on separate lines
    assert first.read_text() == order_message.replace("\r", "\n")


def test_save_message_unsafe_characters_stay_in_output_dir(tmp_path):
    output_file = receiving.save_message(
        "MSH|", tmp_path, "2026 12", "../../etc/x", "ORM^O01"
    )

    assert output_file.parent == tmp_path
    assert output_file.name == "2026-12_..-..-etc-x_ORM^O01.txt"


def test_create_ack_accepted(order_message):
    ack = receiving.create_ack(order_message, "AA")
    msh, msa = ack.split("\r")[:2]
    msh_fields = msh.split("|")

    # sender and receiver are swapped
    assert msh_fields[2:6] == ["Genomics", "218", "Epic", "CUH"]
    assert msh_fields[8] == "ACK"
    # processing ID of the original message
    assert msh_fields[10] == "T"
    assert msa == "MSA|AA|CTRL123"


def test_create_ack_unparseable_message():
    ack = receiving.create_ack("garbage", "AR", "Message could not be parsed")

    assert "MSA|AR||Message could not be parsed" in ack


def test_get_msh_fields_no_msh():
    assert receiving.get_msh_fields("PID|1") == {}
