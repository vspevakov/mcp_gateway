ARG PYTHON_IMAGE=python:3.12.12-slim@sha256:f3fa41d74a768c2fce8016b98c191ae8c1bacd8f1152870a3f9f87d350920b7c
FROM ${PYTHON_IMAGE}
WORKDIR /app
ENV PYTHONPATH=/app/src PYTHONDONTWRITEBYTECODE=1
COPY requirements.lock .
RUN python -m pip install --no-cache-dir --require-hashes -r requirements.lock && python -m pip check
COPY src/ src/
COPY migrations/ migrations/
COPY scripts/compile_catalog.py scripts/
COPY catalog/ catalog/
USER 65532:65532
CMD ["uvicorn","mcp_gateway.api:create_app","--factory","--host","0.0.0.0","--port","8000"]
