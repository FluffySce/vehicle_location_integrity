FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /app
COPY requirements.txt .
RUN python -m pip install --no-cache-dir -r requirements.txt
COPY main.py config.py driving.py motion.py publishing.py sensors.py simulation.py ./
USER 10001:10001
ENTRYPOINT ["python", "main.py"]
