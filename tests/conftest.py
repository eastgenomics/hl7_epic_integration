import pytest


# order message as sent by Epic, segments separated by carriage returns
ORDER_MESSAGE = "\r".join(
    [
        "MSH|^~\\&|Epic|CUH|Genomics|218|20261216120000||ORM^O01|CTRL123|T|2.5.1",
        "PID|1||12345^^^MRN||DOE^JOHN",
        "ORC|NW|ORD1||PLACER-SPEC1^EPC",
        "OBR|1|ORD1",
        "ZSP|1|INSTR1",
    ]
)


@pytest.fixture
def order_message() -> str:
    return ORDER_MESSAGE
