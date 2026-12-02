# File: Dockerfile
FROM python:3.12-slim

WORKDIR /app

ENV PYTHONUNBUFFERED=1

RUN pip install --no-cache-dir requests networkx

COPY index.html /app/index.html
COPY settings.py /app/settings.py
COPY plugins.py /app/plugins.py
COPY database.py /app/database.py
COPY crawl_queue.py /app/crawl_queue.py
COPY gephi.py /app/gephi.py
COPY duolingo_client.py /app/duolingo_client.py
COPY profile_viewer.py /app/profile_viewer.py
COPY exporters.py /app/exporters.py
COPY backfill.py /app/backfill.py
COPY discord_integration.py /app/discord_integration.py
COPY discord_commands.py /app/discord_commands.py
COPY cluster.py /app/cluster.py
COPY web_server.py /app/web_server.py
COPY duolingo_crawler.py /app/duolingo_crawler.py

VOLUME ["/data"]

ENV DUO_DATA_DIR=/data
ENV DUO_HOST=0.0.0.0
ENV DUO_PORT=8000

EXPOSE 8000

CMD ["python", "duolingo_crawler.py"]