# Worker image (SQLite or PostgreSQL storage). Mount a private directory holding config.json (and the SQLite
# database next to it) at /data, pass secrets as environment variables, and put
# a TLS reverse proxy or tunnel in front of port 8731.
FROM python:3.12-slim AS build
WORKDIR /src
COPY pyproject.toml README.md LICENSE ./
COPY babojubus ./babojubus
RUN pip install --no-cache-dir --prefix=/install ".[postgres]"

FROM python:3.12-slim
RUN useradd --system --uid 10001 --home-dir /data --shell /usr/sbin/nologin babojubus \
    && mkdir -p /data && chown 10001:10001 /data && chmod 700 /data
COPY --from=build /install /usr/local
USER 10001
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 BABOJUBUS_CONFIG=/data/config.json
VOLUME ["/data"]
EXPOSE 8731
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s \
    CMD ["python", "-c", "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8731/healthz', timeout=4)"]
ENTRYPOINT ["babojubus"]
CMD ["worker", "--oauth", "--host", "0.0.0.0", "--port", "8731"]
