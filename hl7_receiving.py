"""
Receive HL7 messages from Epic over TCP (MLLP), save them to file and send
back an ACK message.

A FastAPI app runs alongside the TCP server so that the status of the
service can be checked over HTTP, e.g. `uvicorn hl7_receiving:app`
"""

import asyncio
import json
import logging
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, Response, status

from hl7 import mllp, receiving, utils

CONFIG = json.loads(
    (Path(__file__).parent / "configs" / "hl7_receiving.json").read_text()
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

# TCP server configuration (host and port to listen to)
TCP_HOST = CONFIG["tcp_host"]
TCP_PORT = CONFIG["tcp_port"]

# maximum size of a single message, in bytes
MAX_MESSAGE_SIZE = CONFIG["max_message_size"]

# directory to store the HL7 messages received
RESPONSE_DIR = Path(CONFIG["response_dir"])

# background task running the TCP server, used by the status endpoint
tcp_server_task: asyncio.Task | None = None


def process_message(data: bytes) -> str | None:
    """Save and validate a HL7 message received, and create the ACK to
    send back for it:
    - "AA" (accepted) if the message is valid
    - "AE" (error) if the message is missing required segments
    - "AR" (rejected) if the message couldn't be parsed

    Parameters
    ----------
    data : bytes
        HL7 message received, with or without MLLP framing bytes

    Returns
    -------
    str | None
        ACK message in ER7 format, or None if it couldn't be created
    """

    message_str = mllp.remove_mllp_framing(data)
    message = receiving.parse_hl7_message(message_str)

    # save every message received, even the invalid ones
    datetime_msg, sample_id, message_type = receiving.get_message_details(
        message
    )
    receiving.save_message(
        message_str, RESPONSE_DIR, datetime_msg, sample_id, message_type
    )

    if message is None:
        ack_code, error_text = "AR", "Message could not be parsed"
    elif not receiving.validate_message(message):
        ack_code = "AE"
        error_text = "Message validation failed: missing required segments"
    else:
        ack_code, error_text = "AA", None

    logger.info(f"Message for sample {sample_id} gets {ack_code} ACK")

    return receiving.create_ack(message_str, ack_code, error_text)


async def handle_tcp_connection(
    reader: asyncio.StreamReader, writer: asyncio.StreamWriter
):
    """Handle an incoming TCP connection and process the HL7 messages
    received through it until the client closes the connection.

    Messages are read one at a time up to the MLLP end bytes, so a message
    split over several TCP packets, or several messages sent at once, are
    handled correctly.

    Parameters
    ----------
    reader : asyncio.StreamReader
        Stream reader for the TCP connection
    writer : asyncio.StreamWriter
        Stream writer for the TCP connection
    """

    addr = writer.get_extra_info("peername")
    logger.info(f"Connection from {addr}")

    while True:
        # set when the client closes the connection
        connection_closed = False

        try:
            data = await reader.readuntil(mllp.MLLP_END)
        except asyncio.IncompleteReadError as e:
            # connection closed, process anything received without the
            # MLLP end bytes
            data = e.partial
            connection_closed = True
        except asyncio.LimitOverrunError:
            logger.error(
                f"Message from {addr} is bigger than {MAX_MESSAGE_SIZE} bytes, "
                "closing connection"
            )
            break

        if data.strip():
            logger.info(f"Received {len(data)} bytes from {addr}")

            try:
                ack = process_message(data)
            except Exception:
                # e.g. the message couldn't be saved. Don't send an ACK so
                # that Epic resends the message, but keep the connection open
                # for the next ones
                logger.exception(f"Couldn't process message from {addr}")
                ack = None

            if ack:
                try:
                    writer.write(mllp.wrap_with_mllp(ack))
                    await writer.drain()
                    logger.info(f"Sent ACK to {addr}")
                except ConnectionError:
                    logger.warning(
                        f"Couldn't send ACK, {addr} closed the connection"
                    )
                    break

        if connection_closed:
            break

    logger.info(f"Connection closed from {addr}")
    writer.close()
    await writer.wait_closed()


async def start_tcp_server():
    """Start the TCP server listening for incoming HL7 messages"""

    server = await asyncio.start_server(
        handle_tcp_connection,
        host=TCP_HOST,
        port=TCP_PORT,
        limit=MAX_MESSAGE_SIZE,
    )
    logger.info(f"TCP server listening on {TCP_HOST}:{TCP_PORT}")

    async with server:
        await server.serve_forever()


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Run the TCP server in the background while the FastAPI app runs

    Parameters
    ----------
    app : FastAPI
        FastAPI app
    """

    global tcp_server_task

    utils.check_writable_directories(RESPONSE_DIR)

    tcp_server_task = asyncio.create_task(start_tcp_server())
    tcp_server_task.add_done_callback(log_tcp_server_failure)

    # FastAPI app runs here
    yield

    # stop the TCP server when the FastAPI app shuts down
    tcp_server_task.cancel()

    try:
        await tcp_server_task
    except asyncio.CancelledError:
        logger.info("TCP server stopped")
    except Exception:
        # already logged by log_tcp_server_failure
        pass


def log_tcp_server_failure(task: asyncio.Task):
    """Log the error if the TCP server stops because of one (e.g. the port is
    already in use), as exceptions in background tasks are otherwise silent

    Parameters
    ----------
    task : asyncio.Task
        Task running the TCP server
    """

    if not task.cancelled() and task.exception():
        logger.error(
            "TCP server stopped with an error", exc_info=task.exception()
        )


app = FastAPI(lifespan=lifespan)


@app.get("/")
async def read_root(response: Response) -> dict:
    """HTTP endpoint to check the status of the service. Returns a 503 status
    if the TCP server isn't running

    Parameters
    ----------
    response : Response
        Response, used to set the status code

    Returns
    -------
    dict
        Message with the server status
    """

    if tcp_server_task is None or tcp_server_task.done():
        response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE
        return {"message": "TCP listener is not running"}

    return {"message": "HTTP server is running alongside TCP listener"}
