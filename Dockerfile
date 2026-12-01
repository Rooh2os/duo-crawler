FROM python:3.12-slim

WORKDIR /app

RUN pip install --no-cache-dir requests networkx

COPY index.html /app/index.html
COPY settings.py /app/settings.py
COPY database.py /app/database.py
COPY gephi.py /app/gephi.py
COPY duolingo_client.py /app/duolingo_client.py
COPY discord_integration.py /app/discord_integration.py
COPY duolingo_crawler.py /app/duolingo_crawler.py

VOLUME ["/data"]

ENV DUO_DATA_DIR=/data
ENV DUO_HOST=0.0.0.0
ENV DUO_PORT=8000

EXPOSE 8000

CMD ["python", "duolingo_crawler.py"]