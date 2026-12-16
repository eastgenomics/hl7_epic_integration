import logging
import uuid

from hl7 import utils


logger = logging.getLogger(__name__)


def generate_control_id() -> str:
    """Generate a unique message control ID (MSH-10)

    Returns
    -------
    str
        Control ID of 20 characters, the maximum length for MSH-10
    """

    return uuid.uuid4().hex[:20]


def create_msh(timestamp: str, msh_config: dict) -> str:
    """Create the MSH segment for ORU^R01 messages

    Parameters
    ----------
    timestamp : str
        String representing the timestamp of the message
    msh_config : dict
        Values for the MSH fields from the "msh" section of the sending
        config: sending_application, sending_facility, receiving_application,
        receiving_facility, security, processing_id and version

    Returns
    -------
    str
        MSH segment
    """

    return "|".join(
        [
            "MSH",
            "^~\\&",  # need to escape the backslash
            msh_config["sending_application"],
            msh_config["sending_facility"],
            msh_config["receiving_application"],
            msh_config["receiving_facility"],
            timestamp,
            msh_config["security"],
            "ORU^R01",
            # each message needs its own control ID: it's how Epic matches
            # the ACK to the message and detects duplicates
            generate_control_id(),
            # T for test, P for production
            msh_config["processing_id"],
            msh_config["version"],
            "",
            "",
            "",
            "AL",
            "AL",
        ]
    )


def format_segment(
    segments: list,
    segment_to_change: str,
    segment_count: int,
    change: str,
) -> list:
    """Make a change in a segment in the order message

    Parameters
    ----------
    segments : list
        List of segments from the order message
    segment_to_change : str
        Segment to change
    segment_count : int
        Position at which the change will take place
    change : str
        Value of the change

    Returns
    -------
    list
        List of segments modified by the change

    Raises
    ------
    ValueError
        If the segment is missing or present more than once
    """
    segment_position = None
    new_segment = None

    for i, segment in enumerate(segments):
        if segment.startswith(f"{segment_to_change}|"):
            if segment_position is not None:
                msg = f"Multiple {segment_to_change} have been found"
                logger.error(msg)
                raise ValueError(msg)

            segment_position = i
            new_segment = segment.split("|")

            # empty fields at the end of a segment can be left out in HL7, so
            # add them back if the segment is too short to host the change
            if len(new_segment) <= segment_count:
                new_segment.extend(
                    [""] * (segment_count + 1 - len(new_segment))
                )

            new_segment[segment_count] = change

    if segment_position is None:
        msg = f"No {segment_to_change} segment present in the order message"
        logger.error(msg)
        raise ValueError(msg)

    segments[segment_position] = "|".join(new_segment)

    return segments


def build_new_message(
    order_message: list, result_message: list, msh_config: dict
) -> str:
    """Build new result message

    Parameters
    ----------
    order_message : list
        List containing all the segments of the order message
    result_message : list
        List containing all the segments of the result message
    msh_config : dict
        Values for the MSH fields, see create_msh

    Returns
    -------
    str
        Message ready to be sent, without the MLLP framing
    """

    new_message = []

    timestamp = utils.generate_timestamp()
    order_message = format_segment(order_message, "ORC", 1, "RE")
    order_message = format_segment(order_message, "OBR", 22, timestamp)
    new_message.append(create_msh(timestamp, msh_config))
    new_message.extend(order_message)
    new_message.extend(result_message)
    new_message = "\r".join(new_message)

    if not new_message.endswith("\r"):
        new_message += "\r"

    return new_message
