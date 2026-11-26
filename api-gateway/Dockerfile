FROM python:3.13-slim

WORKDIR /app

COPY api-gateway/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt \
    && useradd --create-home --uid 1000 appuser

COPY common ./common
COPY api-gateway/app ./app
COPY api-gateway/entrypoint.sh .
RUN chmod +x entrypoint.sh

ENV PYTHONUNBUFFERED=1
USER appuser

CMD ["./entrypoint.sh"]
