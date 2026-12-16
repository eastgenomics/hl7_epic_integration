# hl7_epic_integration

Exchange HL7 v2 messages with Epic over TCP (MLLP). Receiving and sending run
as two separate services so that a problem on one side doesn't affect the
other.

```
Epic ──TCP──> hl7_receiving.py ──> received_messages/

send_message.py ──> outbox/ ──> hl7_sending.py ──TCP──> Epic
                                     │
                                     ├──> sent_messages/    (AA)
                                     └──> failed_messages/  (AE/AR, with the ACK)
```

## Setup

Python 3.10+

```
pip install -r requirements.txt
```

Configuration is in `configs/`:

- `hl7_receiving.json`: port to listen to, directory for the messages received
- `hl7_sending.json`: Epic host and port (`epic_host`, `epic_port`, must be
  set), outbox/sent/failed directories, timings, and the MSH values of the
  messages sent. Set `msh.processing_id` to `P` for production

## Receiving

```
uvicorn hl7_receiving:app --port 8000
```

Listens for messages from Epic, saves each one in `received_messages/` and
sends back an ACK: AA (valid), AE (missing MSH/PID/ORC) or AR (can't be
parsed). `GET /` returns 503 if the TCP listener isn't running.

## Sending

Start the sending service:

```
uvicorn hl7_sending:app --port 8001
```

Queue a result message built from an order message and a result message:

```
python send_message.py order_message.txt result_message.txt
```

The message is written to `outbox/`. The service sends the queued messages
one at a time over a single connection to Epic and checks that the ACK
matches the message's control ID. If the connection drops or no ACK is
received, the message stays in the outbox and is sent again after
reconnecting. `GET /` shows whether the service is connected to Epic and how
many messages are queued.

Use `--test` to print the message instead of queueing it.

## Tests

```
pip install -r requirements-dev.txt
pytest
```
