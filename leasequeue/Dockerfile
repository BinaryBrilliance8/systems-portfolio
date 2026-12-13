FROM python:3.14.3-slim AS base
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_DISABLE_PIP_VERSION_CHECK=1
WORKDIR /app
RUN useradd --uid 10001 --create-home --user-group runner \
    && install -d -o runner -g runner /data /app/results
COPY requirements.txt ./
RUN python -m pip install --no-cache-dir -r requirements.txt && python -m pip check
COPY leasequeue/*.py ./leasequeue/

FROM base AS test
COPY requirements-dev.txt ./
RUN python -m pip install --no-cache-dir -r requirements-dev.txt && python -m pip check
COPY examples/*.py ./examples/
COPY proof/*.py ./proof/
COPY tests/*.py ./tests/
COPY verify.py ./
USER runner
CMD ["python", "verify.py"]

FROM base AS runtime
USER runner
EXPOSE 8000
HEALTHCHECK --interval=10s --timeout=3s --start-period=5s CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/readyz', timeout=2)"
CMD ["python", "-m", "leasequeue", "serve", "--host", "0.0.0.0", "--db", "/data/jobs.sqlite"]
