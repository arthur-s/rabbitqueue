FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

# Copy packaging metadata and source
COPY pyproject.toml README.md ./
COPY src ./src

# Install rabbitqueue and its runtime dependencies
RUN pip install --upgrade pip \
    && pip install .

# Run as non-root user
RUN useradd --create-home --shell /bin/bash rabbitqueue \
    && chown -R rabbitqueue:rabbitqueue /app
USER rabbitqueue

ENTRYPOINT ["rabbitqueue"]
CMD ["worker"]
