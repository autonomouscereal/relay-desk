# coordd over TLS. Build from the repository root:
#   docker build -f platform/deploy/docker/Dockerfile -t relay-desk-coordd .
FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
COPY platform/backend/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt \
    && groupadd --gid 10001 relay && useradd --uid 10001 --gid 10001 --no-create-home relay
COPY platform/backend /app/relay/backend
COPY platform/migrations /app/relay/migrations
COPY platform/web/dist /app/relay/web/dist
COPY platform/CONTRACT.md platform/TOPICS.md platform/openapi.json /app/relay/
COPY platform/deploy/docker/launch_tls.py /app/launch_tls.py
ENV PYTHONPATH=/app/relay
USER 10001:10001
WORKDIR /app/relay
EXPOSE 27831
CMD ["python", "-B", "/app/launch_tls.py"]
