FROM python:3.12-slim-bookworm@sha256:54c85f3c47607a77f32adec749d3c81d1348bf25833671f512b26a9b6d778cb3
COPY service/gateway/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
COPY src /opt/hw5/src
ENV PYTHONPATH=/opt/hw5/src
WORKDIR /app
COPY config/models.json /app/config/models.json
COPY service/gateway/app.py /app/app.py
CMD ["python", "/app/app.py"]
