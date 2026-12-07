FROM python:3.13-slim

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app

COPY pyproject.toml ./
COPY src ./src
COPY contracts ./contracts
RUN pip install --no-cache-dir . && useradd --create-home app

ENV PAD_CONTRACTS_DIR=/app/contracts
USER app
