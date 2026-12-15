FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY . .
RUN mkdir -p /data && chown -R nobody:nogroup /app /data
USER nobody
ENV HOST=0.0.0.0
ENV PORT=8000
ENV DB_PATH=/data/wanzar.db
EXPOSE 8000
CMD uvicorn main:app --host ${HOST:-0.0.0.0} --port ${PORT:-8000} --ws-ping-interval 20 --ws-ping-timeout 20
