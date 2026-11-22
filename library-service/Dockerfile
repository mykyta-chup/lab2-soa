FROM python:3.13-slim

WORKDIR /app

COPY library-service/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt \
    && useradd --create-home --uid 1000 appuser

COPY common ./common
COPY library-service/app ./app
COPY library-service/entrypoint.sh .
RUN chmod +x entrypoint.sh

ENV PYTHONUNBUFFERED=1
USER appuser

CMD ["./entrypoint.sh"]
