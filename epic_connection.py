import argparse
import json
import logging
import re
import select
import socket
import sys
import time

from hl7 import mllp

# port for local communication with the send_message.py script
LOCAL_PORT = 2000


logger = logging.getLogger(__name__)


def connect_to_socket(
    sock: socket.socket, host: str, port: int
) -> socket.socket:
    """Connect to the specified host and port

    Parameters
    ----------
    sock : socket.socket
        Socket object
    host : str
        String for the host to connect to
    port : int
        Port number

    Returns
    -------
    socket.socket
        Socket object
    """

    try:
        sock.connect((host, port))
    except Exception as e:
        logger.exception(f"Failed connection to {host}:{port}")
        raise e

    return sock


def send_message_to_epic(
    epic_socket: dict, messages: dict, host: str, port: int
):
    """Send message to epic

    Parameters
    ----------
    epic_socket : dict
        Dict containing the socket to use
    messages : dict
        Dict containing the message and its origin
    host : str
        Host IP for the Epic environment
    port : int
        Port for the Epic environment
    """

    logger.info("Trying to send messages")

    for source, msg in messages.items():
        attempt = 0
        success = False
        logger.info(f"Message from {source}")

        # attempt to reconnect 5 times to the host if the connection is reset
        # on their side
        while attempt < 5:
            try:
                epic_socket["socket"].sendall(mllp.wrap_with_mllp(msg))
                data = epic_socket["socket"].recv(1024)

                if data:
                    logger.info(f"Received ack message back: {data}")
                else:
                    logger.info("No ACK message received from Epic")

                success = True
                break

            except ConnectionError:
                attempt += 1
                logger.exception(
                    (
                        "Failed to send message (probably due to connection "
                        "reset on Epic side. Attempting to reconnect in 5 "
                        f"minutes: {attempt}/5)"
                    )
                )
                epic_socket["socket"].close()
                time.sleep(60)
                try:
                    new_socket = socket.socket(
                        socket.AF_INET, socket.SOCK_STREAM
                    )
                    epic_socket["socket"] = connect_to_socket(
                        new_socket, host, port
                    )
                except OSError:
                    # reconnection failed: count it as an attempt and retry
                    # rather than crashing the whole process
                    logger.exception(
                        f"Reconnection attempt {attempt}/5 to {host}:{port} "
                        "failed"
                    )

            except Exception as e:
                logger.exception(f"Error when trying to send the message: {e}")
                break

        if success is False:
            return


def main(host: str, port: int):
    """Main function to connect to Epic, start the local server and if
    necessary start the scheduling of jobs

    Parameters
    ----------
    host : str
        Host IP for Epic
    port : int
        Port for Epic
    """

    logging.basicConfig(
        filename="hl7_sending_messages.log",
        level=logging.DEBUG,
        format=(
            "%(asctime)s - %(levelname)7s - "
            "%(filename)18s : %(funcName)25s() - "
            "%(message)s"
        ),
    )

    logger.info(f"Command line: `{' '.join(sys.argv)}`")

    epic_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    epic_socket_holder = {"socket": connect_to_socket(epic_socket, host, port)}
    logger.info(f"Initial connection to {host}:{port}")

    # setup the local server
    local_server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    local_server.bind(("127.0.0.1", LOCAL_PORT))
    local_server.listen(1)
    logger.info("Started local server")

    read_list = [local_server]
    size_message_pattern = r"Sending : (?P<size>[0-9]+)"

    while True:
        # allows for the while loop to not get stuck on the acceptance of
        # socket connection and allowing the scheduling to get triggered
        readable, writable, errored = select.select(read_list, [], [], 0)

        for s in readable:
            if s is local_server:
                conn, _ = local_server.accept()
                received = b""

                # the size message ends with a newline. The data can arrive in
                # the same chunk as the size message, so keep receiving until
                # the newline is found
                while b"\n" not in received:
                    data_chunk = conn.recv(1024)

                    if not data_chunk:
                        break

                    received += data_chunk

                size_message, _, data_msg = received.partition(b"\n")

                # look for a message that contains a defined content for
                # getting the size of the subsequent data message
                size_info = re.fullmatch(
                    size_message_pattern, size_message.decode()
                )

                if size_info:
                    size_data = int(size_info.group("size"))
                    logger.debug(f"Data will be {size_data} bytes of length")
                    conn.sendall("Received size data".encode())

                    while size_data > len(data_msg):
                        # while there is data left in the next message,
                        # continue receiving data
                        data_chunk = conn.recv(1024)

                        if not data_chunk:
                            break

                        data_msg += data_chunk

                    if len(data_msg) != size_data:
                        logger.error(
                            "Length of data received doesn't match size "
                            "information received ahead of time: "
                            f"{len(data_msg)} != {size_data}"
                        )
                    else:
                        try:
                            json_data = json.loads(data_msg.decode())
                        except (json.JSONDecodeError, UnicodeDecodeError):
                            logger.exception(
                                f"Received {data_msg} but not in JSON format"
                            )
                        else:
                            conn.sendall("Data received".encode())
                            logger.debug(json_data)
                            send_message_to_epic(
                                epic_socket_holder, json_data, host, port
                            )

                elif received:
                    logger.error(
                        f"Received {received} without a valid size message"
                    )

                conn.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description=(
            "This script starts a connection using the given host and port. "
            "It also starts a local server to receive messages using the 2000 "
            "port."
        )
    )
    parser.add_argument("host", help="Host to connect to")
    parser.add_argument(
        "port", type=int, help="Port to use to connect to the host"
    )
    args = parser.parse_args()
    main(args.host, args.port)
