FROM python:3.11-slim
WORKDIR /app
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt && useradd -u 10002 -M generator
COPY worker.py ./
USER generator
EXPOSE 8100
CMD ["python","worker.py"]
