FROM python:3.14.3-slim AS base
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_DISABLE_PIP_VERSION_CHECK=1
WORKDIR /app
RUN useradd --uid 10001 --create-home --user-group runner \
    && install -d -o runner -g runner /data /app/results
COPY artifactgraph/*.py ./artifactgraph/
COPY examples/pipeline.json examples/orders.jsonl examples/customers.jsonl ./examples/

FROM base AS test
COPY proof/*.py ./proof/
COPY tests/*.py ./tests/
COPY verify.py ./
USER runner
CMD ["python", "verify.py"]

FROM base AS runtime
USER runner
ENTRYPOINT ["python", "-m", "artifactgraph"]
CMD ["examples/pipeline.json", "--workspace", "examples", "--output", "/data/output", "--cache", "/data/cache", "--workers", "2"]
