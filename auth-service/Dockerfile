FROM python:3.13-slim

WORKDIR /app

COPY auth-service/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt \
    && useradd --create-home --uid 1000 appuser

COPY common ./common
COPY auth-service/app ./app
COPY auth-service/entrypoint.sh .
RUN chmod +x entrypoint.sh

ENV PYTHONUNBUFFERED=1
USER appuser

CMD ["./entrypoint.sh"]
