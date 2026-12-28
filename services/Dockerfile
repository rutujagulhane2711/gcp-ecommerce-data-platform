FROM python:3.12-slim
WORKDIR /app
COPY services/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY services /app/services
COPY sql /app/sql
COPY contracts /app/contracts
ENV PYTHONUNBUFFERED=1
USER 10001
