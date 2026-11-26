FROM python:3.12-slim-bookworm@sha256:54c85f3c47607a77f32adec749d3c81d1348bf25833671f512b26a9b6d778cb3
COPY service/stream-worker/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
COPY src /opt/hw5/src
ENV PYTHONPATH=/opt/hw5/src PYTHONUNBUFFERED=1
WORKDIR /app
COPY service/stream-worker/app.py /app/app.py
CMD ["python", "/app/app.py"]
