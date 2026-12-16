"""
Functions to queue HL7 messages in the outbox directory and send them to Epic
over TCP (MLLP)
"""

import asyncio
import logging
import os
from pathlib import Path

from hl7 import mllp

logger = logging.getLogger(__name__)

# extension of the files in the outbox directory that are ready to be sent
MESSAGE_EXTENSION = ".hl7"

# ACK codes meaning the message was accepted (original and enhanced mode)
ACCEPTED_ACK_CODES = {"AA", "CA"}


def get_control_id(message: str) -> str | None:
    """Get the message control ID (MSH-10) from a HL7 message

    Parameters
    ----------
    message : str
        HL7 message with segments separated by carriage returns

    Returns
    -------
    str | None
        Message control ID, or None if the message has no MSH segment or no
        MSH-10
    """

    for segment in message.split("\r"):
        if segment.startswith("MSH"):
            # MSH-1 is the field separator so MSH-n is at index n - 1
            fields = segment.split(segment[3])
            return fields[9] if len(fields) > 9 and fields[9] else None

    return None


def parse_ack(ack: str) -> tuple:
    """Get the ACK code, the control ID of the message acknowledged and the
    error text from the MSA segment of an ACK message

    Parameters
    ----------
    ack : str
        ACK message with segments separated by carriage returns

    Returns
    -------
    tuple
        MSA-1 (ACK code), MSA-2 (control ID) and MSA-3 (text), empty strings
        for missing values
    """

    for segment in ack.split("\r"):
        if segment.startswith("MSA"):
            fields = segment.split("|") + ["", "", ""]
            return fields[1], fields[2], fields[3]

    return "", "", ""


def queue_message(message: str, outbox_dir: Path, name: str) -> Path:
    """Write a message in the outbox directory for the sending service to
    pick up. The message is written to a temporary file first and then
    renamed, so a half-written file is never sent

    Parameters
    ----------
    message : str
        HL7 message with segments separated by carriage returns
    outbox_dir : Path
        Directory the sending service sends messages from
    name : str
        Name of the file, without extension

    Returns
    -------
    Path
        Path to the file queued
    """

    outbox_dir.mkdir(parents=True, exist_ok=True)
    output_file = outbox_dir / f"{name}{MESSAGE_EXTENSION}"
    tmp_file = outbox_dir / f".{name}.tmp"

    # newline="" so the carriage returns separating segments are kept as is
    with open(tmp_file, "w", newline="") as f:
        f.write(message)

    os.replace(tmp_file, output_file)
    logger.info(f"Queued message in {output_file}")

    return output_file


def get_queued_messages(outbox_dir: Path) -> list:
    """Get the messages waiting to be sent, oldest first

    Parameters
    ----------
    outbox_dir : Path
        Directory the sending service sends messages from

    Returns
    -------
    list
        Paths of the messages to send
    """

    messages = []

    for file in outbox_dir.glob(f"*{MESSAGE_EXTENSION}"):
        try:
            messages.append((file.stat().st_mtime, file.name, file))
        except FileNotFoundError:
            # removed since the directory was listed
            continue

    return [file for _, _, file in sorted(messages)]


def move_message(message_file: Path, destination_dir: Path) -> Path:
    """Move a message file out of the outbox once it has been handled

    Parameters
    ----------
    message_file : Path
        Message file in the outbox
    destination_dir : Path
        Directory to move the file to

    Returns
    -------
    Path
        New path of the message file
    """

    destination_dir.mkdir(parents=True, exist_ok=True)
    destination = destination_dir / message_file.name

    return message_file.replace(destination)


class EpicConnection:
    """Persistent TCP connection to Epic used to send messages one at a time
    and read the ACK for each one. Connects when a message is sent if not
    connected already.

    Any connection problem raises an exception and closes the connection,
    the next message sent will reconnect.
    """

    def __init__(self, host: str, port: int, ack_timeout: float):
        self.host = host
        self.port = port
        self.ack_timeout = ack_timeout
        self.reader: asyncio.StreamReader | None = None
        self.writer: asyncio.StreamWriter | None = None

    @property
    def connected(self) -> bool:
        return self.writer is not None and not self.writer.is_closing()

    async def connect(self):
        """Connect to Epic"""

        self.reader, self.writer = await asyncio.open_connection(
            self.host, self.port
        )
        logger.info(f"Connected to {self.host}:{self.port}")

    async def close(self):
        """Close the connection to Epic, if open"""

        if self.writer is None:
            return

        self.writer.close()

        try:
            await self.writer.wait_closed()
        except (OSError, EOFError):
            # connection already broken, nothing to do
            pass

        self.reader = None
        self.writer = None
        logger.info(f"Connection to {self.host}:{self.port} closed")

    async def send(self, message: str) -> str:
        """Send a message to Epic and wait for its ACK

        Parameters
        ----------
        message : str
            HL7 message with segments separated by carriage returns

        Returns
        -------
        str
            ACK message received, without the MLLP framing

        Raises
        ------
        OSError, EOFError, asyncio.TimeoutError, asyncio.LimitOverrunError
            If the connection failed, was closed by Epic or no ACK was
            received in time. The connection is closed.
        """

        try:
            if not self.connected:
                await self.connect()

            self.writer.write(mllp.wrap_with_mllp(message))
            await self.writer.drain()

            ack = await asyncio.wait_for(
                self.reader.readuntil(mllp.MLLP_END), self.ack_timeout
            )

        except BaseException:
            # the connection can't be trusted anymore (e.g. a late ACK could
            # be read as the ACK of the next message)
            await self.close()
            raise

        return mllp.remove_mllp_framing(ack)
