"""
Build a result message from an order message and a result message, and queue
it in the outbox directory for the sending service (hl7_sending.py) to send
to Epic
"""

import argparse
import json
import logging
from pathlib import Path

from hl7 import hl7_formatting, sending, utils

CONFIG = json.loads(
    (Path(__file__).parent / "configs" / "hl7_sending.json").read_text()
)

logger = logging.getLogger(__name__)


def main(order_message_path: Path, result_message_path: Path, test: bool):
    """Build the message to send and queue it in the outbox directory

    Parameters
    ----------
    order_message_path : Path
        Path to the order message
    result_message_path : Path
        Path to the result message
    test : bool
        If True, print the message built instead of queueing it
    """

    logging.basicConfig(
        filename=CONFIG["log_file"],
        level=logging.DEBUG,
        format=(
            "%(asctime)s - %(levelname)7s - "
            "%(filename)18s : %(funcName)25s() - "
            "%(message)s"
        ),
    )

    logger.info(f"Parsing {order_message_path} and {result_message_path}")

    order_message = utils.parse_hl7_file(order_message_path)
    relevant_hl7_segments = utils.grab_relevant_segments(order_message)
    result_message = utils.parse_hl7_file(result_message_path)
    message = hl7_formatting.build_new_message(
        relevant_hl7_segments, result_message, CONFIG["msh"]
    )

    if test:
        print(message.replace("\r", "\n"))
        return

    timestamp = utils.generate_timestamp()
    control_id = sending.get_control_id(message)
    queued_file = sending.queue_message(
        message, Path(CONFIG["outbox_dir"]), f"{timestamp}_{control_id}"
    )
    logger.info(
        f"Message built from {order_message_path.resolve()} and "
        f"{result_message_path.resolve()} queued as {queued_file}"
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description=(
            "Build a result message from an order message and a result "
            "message, and queue it for the sending service (hl7_sending.py) "
            "to send to Epic."
        )
    )
    parser.add_argument(
        "order_message_path", type=Path, help="Path to the order message"
    )
    parser.add_argument(
        "result_message_path", type=Path, help="Path to the result message"
    )
    parser.add_argument(
        "-t",
        "--test",
        action="store_true",
        default=False,
        help="Print the message built instead of queueing it",
    )
    args = parser.parse_args()
    main(args.order_message_path, args.result_message_path, args.test)
