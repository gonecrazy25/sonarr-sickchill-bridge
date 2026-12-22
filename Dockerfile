FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt \
    && mkdir -p /config \
    && chown 10001:10001 /config \
    && chmod 700 /config
COPY app.py downloads.py recovery.py .
USER 10001:10001
EXPOSE 8989
CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "8989"]
