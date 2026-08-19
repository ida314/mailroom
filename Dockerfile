# arm64 target (DGX Spark), same as job-tracker's images.
FROM python:3.14-slim

# isync is the only system dependency. It is a single small C binary, and having it in
# here rather than in a sidecar is what lets one in-process lock cover the whole mail
# cycle instead of inventing cross-container mutual exclusion over a shared volume.
RUN apt-get update \
 && apt-get install -y --no-install-recommends isync ca-certificates curl \
 && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Dependencies first, so a code change does not reinstall them.
COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY pyproject.toml README.md ./
COPY mailroom ./mailroom
RUN pip install --no-cache-dir --no-deps -e .

# /mail is the record and is read-only to this process: mbsync writes it, and mbsync runs
# as our child. /data is derived and disposable.
ENV MAILROOM_MAILDIR=/mail \
    MAILROOM_DB=/data/index.db \
    MAILROOM_ANNOTATIONS=/data/annotations.db \
    MAILROOM_MBSYNC_CONFIG=/etc/mailroom/mbsyncrc \
    MAILROOM_IMAP_PASSWORD_FILE=/run/secrets/imap-password \
    MAILROOM_CLIENTS_FILE=/run/secrets/clients.json \
    MAILROOM_HOST=0.0.0.0 \
    MAILROOM_PORT=8088
VOLUME ["/mail", "/data"]
EXPOSE 8088

# Declared last so that changing it does not invalidate any layer above. A host that
# failed to pull is otherwise indistinguishable from one that succeeded.
ARG GIT_SHA=unknown
ENV MAILROOM_REVISION=${GIT_SHA}
LABEL org.opencontainers.image.title="mailroom" \
      org.opencontainers.image.description="The one service on this box that holds IMAP credentials." \
      org.opencontainers.image.revision=${GIT_SHA}

HEALTHCHECK --interval=30s --timeout=5s --start-period=120s \
  CMD curl -fsS http://127.0.0.1:8088/healthz || exit 1

ENTRYPOINT ["python", "-m", "mailroom.cli"]
CMD ["serve"]
