import datetime
import os
from pathlib import Path, PosixPath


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


def check_writable_directories(*directories: Path):
    """Create the directories if needed and check that the service can write
    to them, so that a permission problem stops the service when it starts
    rather than when the first message arrives

    Parameters
    ----------
    *directories : Path
        Directories the service writes to

    Raises
    ------
    PermissionError
        If a directory can't be created or written to
    """

    for directory in directories:
        try:
            directory.mkdir(parents=True, exist_ok=True)
        except PermissionError as e:
            raise PermissionError(
                f"Can't create {directory} as user {os.getuid()}: check the "
                "owner and permissions of its parent directory"
            ) from e

        if not os.access(directory, os.W_OK | os.X_OK):
            raise PermissionError(
                f"{directory} isn't writable by user {os.getuid()}: check the "
                "owner and permissions of the directory"
            )
