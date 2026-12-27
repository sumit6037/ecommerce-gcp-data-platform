FROM python:3.11-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PORT=8080
WORKDIR /app
COPY pyproject.toml ./
COPY commerce ./commerce
RUN pip install --no-cache-dir .
COPY contracts ./contracts
COPY sql ./sql
COPY services ./services
USER 65532:65532
CMD ["python", "-m", "commerce", "serve"]
