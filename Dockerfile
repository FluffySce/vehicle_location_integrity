FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

COPY requirements.txt ./
RUN python -m pip install --no-cache-dir --index-url https://pypi.tuna.tsinghua.edu.cn/simple -r requirements.txt

COPY services/fusion/join.py services/fusion/main.py services/fusion/policy.py services/fusion/
USER 10001:10001

ENTRYPOINT ["python", "-m", "services.fusion.main"]
