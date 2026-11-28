FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

COPY requirements.txt ./
RUN python -m pip install --no-cache-dir \
    --index-url https://pypi.tuna.tsinghua.edu.cn/simple \
    -r requirements.txt

COPY services/collector/main.py services/collector/main.py

RUN mkdir -p /app/data && chown 10001:10001 /app/data
USER 10001:10001

ENTRYPOINT ["python", "services/collector/main.py"]
