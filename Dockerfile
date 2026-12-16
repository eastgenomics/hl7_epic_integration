# Image for the HL7 receiving and sending services. The same image runs
# both, the service is chosen by the command (see deploy/docker-compose.yml)
#
# The configs and the data directory are mounted when the container starts,
# so the image doesn't need rebuilding to change the config

FROM python:3.12-slim

# don't write .pyc files and don't buffer the output
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY hl7/ hl7/
COPY hl7_receiving.py hl7_sending.py ./
# default configs, replaced by the ones mounted from deploy/configs
COPY configs/ configs/

# run as a non root user by default. deploy/docker-compose.yml runs the
# containers as the user deploying them instead (APP_UID/APP_GID in .env)
RUN useradd --uid 1000 --no-create-home appuser \
    && mkdir -p /app/data \
    && chown appuser /app/data
USER appuser

# a single worker: only one process can listen on the HL7 port, and several
# senders would send the same messages
CMD ["uvicorn", "hl7_receiving:app", "--host", "127.0.0.1", "--port", "8000"]
