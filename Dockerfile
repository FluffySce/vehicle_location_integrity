FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    OPENBLAS_NUM_THREADS=1 \
    OMP_NUM_THREADS=1

WORKDIR /app

COPY requirements.txt ./
RUN python -m pip install --no-cache-dir --index-url https://pypi.tuna.tsinghua.edu.cn/simple -r requirements.txt

COPY services/ml/features.py services/ml/main.py services/ml/model.py services/ml/
COPY services/ml/artifacts/models.joblib services/ml/artifacts/models.joblib
USER 10001:10001

ENTRYPOINT ["python", "-m", "services.ml.main"]
