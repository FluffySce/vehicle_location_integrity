FROM node:22-alpine AS frontend
WORKDIR /build
COPY dashboard/frontend/package.json dashboard/frontend/package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY dashboard/frontend/ ./
RUN npm run build

FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app
COPY requirements.txt ./
COPY dashboard/backend/requirements.txt dashboard/backend/requirements.txt
RUN python -m pip install --no-cache-dir --index-url https://pypi.tuna.tsinghua.edu.cn/simple -r requirements.txt -r dashboard/backend/requirements.txt
COPY fusion-result.schema.json ground-truth.schema.json ./
COPY dashboard/backend/app.py dashboard/backend/app.py
COPY --from=frontend /build/dist dashboard/frontend/dist
USER 10001:10001
EXPOSE 8000
CMD ["uvicorn", "dashboard.backend.app:app", "--host", "0.0.0.0", "--port", "8000"]
