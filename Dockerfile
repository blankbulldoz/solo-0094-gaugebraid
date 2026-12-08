FROM python:3.12-slim-bookworm
WORKDIR /opt/gaugebraid
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
COPY gaugebraid gaugebraid
COPY web web
USER 65534:65534
EXPOSE 8734
CMD ["python3", "-m", "gaugebraid", "--bind", "0.0.0.0", "--data", "/tmp/gaugebraid"]
