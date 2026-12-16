import datetime
from pathlib import PosixPath


def parse_hl7_file(filepath: PosixPath) -> list:
    """Parse a file containing a HL7 message

    Parameters
    ----------
    filepath : PosixPath
        Path to the file to parse

    Returns
    -------
    str
        Content of the file concatenated using carriage returns instead of
        newlines
    """

    with open(filepath) as f:
        message = f.read()
        return [
            segment.rstrip("\r")
            for segment in message.split("\n")
            if segment.strip()
        ]


def grab_relevant_segments(message: list) -> list:
    """From the parsed hl7 message, get the relevant segments for a result
    message

    Parameters
    ----------
    message : list
        Parsed HL7 message

    Returns
    -------
    list
        List of all the relevant segments to be used for the result message
    """

    new_message = []
    relevant_segments = ("PID", "ORC", "OBR")

    for segment in message:
        if segment.startswith(relevant_segments):
            new_message.append(segment)

    return new_message


def generate_timestamp() -> str:
    """Generate timestamp in YYYYMMDDHHmmSS format

    Returns
    -------
    str
        String of the timestamp
    """

    return datetime.datetime.today().strftime("%Y%m%d%H%M%S")
