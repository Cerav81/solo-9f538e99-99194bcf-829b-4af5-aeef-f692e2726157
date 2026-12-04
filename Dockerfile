FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

# 先装依赖，利用 Docker 层缓存
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# 拷贝应用代码
COPY app ./app

# 演练数据（controller.db / k8s_api.db）统一放在 /data，由 compose 卷持久化
RUN mkdir -p /data
ENV DRILL_DB_DIR=/data

EXPOSE 8000 8001

# 默认启动控制器；docker-compose 中 api 服务会覆盖为 api_server
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
