FROM python:3.12-slim
WORKDIR /app
RUN pip install --no-cache-dir prometheus-client==0.21.1 PyMySQL==1.1.1 cryptography==44.0.2
COPY exporter.py .
CMD ["python", "-u", "exporter.py"]
