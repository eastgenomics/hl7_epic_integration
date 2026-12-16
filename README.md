# hl7_epic_integration

Exchange HL7 v2 messages with Epic over TCP (MLLP). Receiving and sending run
as two separate services so that a problem on one side doesn't affect the
other.

```
Epic ──TCP──> hl7_receiving.py ──> received_messages/

messages (.hl7) ──> outbox/ ──> hl7_sending.py ──TCP──> Epic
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

Messages to send are queued by writing them to `outbox/` as `.hl7` files,
with segments separated by carriage returns. Write them under another name
first and rename them once complete (`hl7.sending.queue_message` does this),
so that a half-written file is never sent. The service sends the queued
messages one at a time over a single connection to Epic and checks that the
ACK matches the message's control ID. If the connection drops or no ACK is
received, the message stays in the outbox and is sent again after
reconnecting. `GET /` shows whether the service is connected to Epic and how
many messages are queued.

## Docker

Both services run from the same image, using the files in `deploy/`. See
`deploy/docker-compose.yml` for how to build the image on a machine with
internet access and run it on the server. In short:

```
cd deploy
docker compose build
docker save epic-cloud-connection:1.0.0 | gzip > epic-cloud-connection_1.0.0.tar.gz
# on the server, with deploy/ and the image copied over
docker load < epic-cloud-connection_1.0.0.tar.gz
printf 'APP_UID=%s\nAPP_GID=%s\n' "$(id -u)" "$(id -g)" > .env
mkdir -p data/logs
mkdir -p data/outbox
mkdir -p data/failed_messages
mkdir -p data/sent_messages
mkdir -p data/received_messages
docker compose up -d
```

`.env` makes the containers run as your user on the server, so they can read
`configs/` and write to `data/` with no permission changes. Anything that
writes messages to `data/outbox/` should run as the same user, or create
files readable by it (e.g. with `umask 022`).

Both services check that they can write to their directories when they
start, and stop with a clear error if not. A message in the outbox that
can't be read is skipped (and logged once) without blocking the others. If
a message can't be moved out of the outbox after being sent, the sender
stops rather than sending it to Epic again.

The configs used by the containers are in `deploy/configs/` (set
`epic_host` and `epic_port` there), and everything the services write goes
to `deploy/data/`. The containers use the host's network directly
(`network_mode: host`), so the server's firewall treats them as if the
services ran without Docker.

## Tests

```
pip install -r requirements-dev.txt
pytest
```
