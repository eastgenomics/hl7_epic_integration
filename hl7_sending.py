"""
Send the HL7 messages queued in the outbox directory to Epic over TCP (MLLP)
and check the ACK received for each one.

Messages are queued by writing them to the outbox directory as ".hl7" files
(see hl7.sending.queue_message). Each message is moved to the sent directory
once Epic accepts it (AA), or to the failed directory if Epic rejects it
(AE/AR). If the connection fails or no ACK is received, the
message stays in the outbox and is sent again after reconnecting.

A FastAPI app runs alongside so that the status of the service can be
checked over HTTP, e.g. `uvicorn hl7_sending:app --port 8001`
"""

import asyncio
import json
import logging
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, Response, status

from hl7 import sending, utils

CONFIG = json.loads(
    (Path(__file__).parent / "configs" / "hl7_sending.json").read_text()
)

logger = logging.getLogger(__name__)

# the log file can be in a directory that doesn't exist yet (e.g. a new
# directory mounted in the Docker container)
Path(CONFIG["log_file"]).parent.mkdir(parents=True, exist_ok=True)

logging.basicConfig(
    level=logging.DEBUG,
    format=(
        "%(asctime)s - %(levelname)7s - "
        "%(filename)18s : %(funcName)25s() - "
        "%(message)s"
    ),
    handlers=[
        logging.FileHandler(CONFIG["log_file"]),
    ],
)

# Epic host and port to send the messages to
EPIC_HOST = CONFIG["epic_host"]
EPIC_PORT = CONFIG["epic_port"]

# directories for the messages to send, sent and rejected by Epic
OUTBOX_DIR = Path(CONFIG["outbox_dir"])
SENT_DIR = Path(CONFIG["sent_dir"])
FAILED_DIR = Path(CONFIG["failed_dir"])

# seconds between checks of the outbox when it's empty
POLL_INTERVAL = CONFIG["poll_interval"]
# seconds to wait for the ACK of a message
ACK_TIMEOUT = CONFIG["ack_timeout"]
# seconds to wait before reconnecting after a connection problem
RECONNECT_DELAY = CONFIG["reconnect_delay"]

# errors meaning the connection to Epic needs to be reset and the message
# sent again
CONNECTION_ERRORS = (
    OSError,
    EOFError,
    asyncio.TimeoutError,
    asyncio.LimitOverrunError,
)



class MessageMoveError(Exception):
    """A message couldn't be moved out of the outbox after being handled.
    Not a connection error on purpose: the sender stops instead of retrying,
    otherwise the message would be sent to Epic again and again"""


# names of the messages in the outbox that couldn't be read, so the error is
# logged once per message rather than at every check of the outbox
unreadable_messages: set = set()

# background task sending the messages and the connection it uses, used by
# the status endpoint
sender_task: asyncio.Task | None = None
epic_connection: sending.EpicConnection | None = None


def read_message_file(message_file: Path) -> str | None:
    """Read a message from the outbox

    Parameters
    ----------
    message_file : Path
        Message file in the outbox

    Returns
    -------
    str | None
        Message, or None if the file couldn't be read (e.g. it isn't readable
        by the user the service runs as). The message stays in the outbox
        and is read again at the next check of the outbox
    """

    try:
        # newline="" to keep the carriage returns separating segments
        with open(message_file, newline="") as f:
            message = f.read()
    except FileNotFoundError:
        # removed since the outbox was listed
        return None
    except OSError as e:
        if message_file.name not in unreadable_messages:
            unreadable_messages.add(message_file.name)
            logger.error(
                f"Can't read {message_file}, skipping it until it can be "
                f"read: {e}"
            )
        return None

    if message_file.name in unreadable_messages:
        unreadable_messages.discard(message_file.name)
        logger.info(f"{message_file} can now be read")

    return message


def move_handled_message(message_file: Path, destination_dir: Path) -> Path:
    """Move a message out of the outbox once it has been handled

    Parameters
    ----------
    message_file : Path
        Message file in the outbox
    destination_dir : Path
        Sent or failed directory

    Returns
    -------
    Path
        New path of the message file

    Raises
    ------
    MessageMoveError
        If the message couldn't be moved
    """

    try:
        return sending.move_message(message_file, destination_dir)
    except OSError as e:
        raise MessageMoveError(
            f"Couldn't move {message_file} to {destination_dir}: {e}. "
            "Stopping the sender so that the message isn't sent to Epic "
            "again. Move the message out of the outbox and fix the "
            "permissions before restarting the service"
        ) from e


async def send_message_file(
    connection: sending.EpicConnection, message_file: Path
):
    """Send a message from the outbox to Epic and move it to the sent or
    failed directory depending on the ACK received

    Parameters
    ----------
    connection : sending.EpicConnection
        Connection to Epic
    message_file : Path
        Message file in the outbox

    Raises
    ------
    CONNECTION_ERRORS
        If the message couldn't be sent or no matching ACK was received. The
        message stays in the outbox.
    MessageMoveError
        If the message couldn't be moved out of the outbox
    """

    message = read_message_file(message_file)

    if message is None:
        return

    control_id = sending.get_control_id(message)

    if control_id is None:
        logger.error(f"{message_file} has no control ID (MSH-10), not sent")
        move_handled_message(message_file, FAILED_DIR)
        return

    logger.info(f"Sending {message_file.name} (control ID {control_id})")
    ack = await connection.send(message)
    ack_code, ack_control_id, error_text = sending.parse_ack(ack)

    if ack_control_id != control_id:
        # the ACK is for another message: the connection is out of sync
        await connection.close()
        raise ConnectionError(
            f"ACK received for {ack_control_id!r} instead of {control_id!r}: "
            f"{ack!r}"
        )

    if ack_code in sending.ACCEPTED_ACK_CODES:
        move_handled_message(message_file, SENT_DIR)
        logger.info(f"{message_file.name} accepted by Epic ({ack_code})")
    else:
        failed_file = move_handled_message(message_file, FAILED_DIR)
        logger.error(
            f"{message_file.name} rejected by Epic ({ack_code}): {error_text}"
        )

        # keep the ACK next to the message to see why it was rejected
        try:
            failed_file.with_suffix(".ack").write_text(ack.replace("\r", "\n"))
        except OSError:
            logger.exception(f"Couldn't save the ACK for {failed_file.name}")


async def run_sender():
    """Send the queued messages to Epic, one at a time, for as long as the
    service runs"""

    global epic_connection

    epic_connection = sending.EpicConnection(EPIC_HOST, EPIC_PORT, ACK_TIMEOUT)
    logger.info(f"Sending messages from {OUTBOX_DIR} to {EPIC_HOST}:{EPIC_PORT}")

    try:
        while True:
            try:
                for message_file in sending.get_queued_messages(OUTBOX_DIR):
                    await send_message_file(epic_connection, message_file)

            except CONNECTION_ERRORS:
                logger.exception(
                    f"Couldn't send message to {EPIC_HOST}:{EPIC_PORT}, "
                    f"retrying in {RECONNECT_DELAY} seconds"
                )
                await asyncio.sleep(RECONNECT_DELAY)
                continue

            await asyncio.sleep(POLL_INTERVAL)

    finally:
        await epic_connection.close()


def log_sender_failure(task: asyncio.Task):
    """Log the error if the sender stops because of one, as exceptions in
    background tasks are otherwise silent

    Parameters
    ----------
    task : asyncio.Task
        Task running the sender
    """

    if not task.cancelled() and task.exception():
        logger.error("Sender stopped with an error", exc_info=task.exception())


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Run the sender in the background while the FastAPI app runs

    Parameters
    ----------
    app : FastAPI
        FastAPI app
    """

    global sender_task

    if not EPIC_HOST or not EPIC_PORT:
        raise ValueError(
            "epic_host and epic_port need to be set in configs/hl7_sending.json"
        )

    # messages are moved out of the outbox into the sent and failed
    # directories, so all three need to be writable
    utils.check_writable_directories(OUTBOX_DIR, SENT_DIR, FAILED_DIR)

    sender_task = asyncio.create_task(run_sender())
    sender_task.add_done_callback(log_sender_failure)

    # FastAPI app runs here
    yield

    # stop the sender when the FastAPI app shuts down
    sender_task.cancel()

    try:
        await sender_task
    except asyncio.CancelledError:
        logger.info("Sender stopped")
    except Exception:
        # already logged by log_sender_failure
        pass


app = FastAPI(lifespan=lifespan)


@app.get("/")
async def read_root(response: Response) -> dict:
    """HTTP endpoint to check the status of the service. Returns a 503 status
    if the sender isn't running

    Parameters
    ----------
    response : Response
        Response, used to set the status code

    Returns
    -------
    dict
        Status of the sender, of the connection to Epic and number of
        messages waiting to be sent
    """

    if sender_task is None or sender_task.done():
        response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE
        return {"message": "Sender is not running"}

    return {
        "message": "Sender is running",
        "connected_to_epic": epic_connection is not None
        and epic_connection.connected,
        "queued_messages": len(sending.get_queued_messages(OUTBOX_DIR)),
    }
