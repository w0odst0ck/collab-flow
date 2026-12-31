# CFAP Dispatcher 容器镜像（deploy/compose.yaml 使用）
#
# 说明：
# - python:3.12-slim 不自带项目运行时依赖（cfap.db 需要 psycopg），这里显式安装。
# - 仓库源码通过 compose volume 以只读方式挂载到 /app（见 compose.yaml），
#   依赖安装进镜像，不写入只读挂载点。
# - ENTRYPOINT 负责：构造容器内 DSN → 执行幂等迁移 → 启动 Dispatcher。
FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONPATH=/app

WORKDIR /app

COPY deploy/requirements.txt /tmp/cfap-requirements.txt
RUN pip install --no-cache-dir -r /tmp/cfap-requirements.txt

COPY deploy/docker-entrypoint.sh /usr/local/bin/cfap-entrypoint.sh
RUN chmod +x /usr/local/bin/cfap-entrypoint.sh

ENTRYPOINT ["/usr/local/bin/cfap-entrypoint.sh"]
