# Build the UI assets with Node 20+ (required by @tailwindcss/oxide native bindings)
FROM node:22-bookworm-slim AS ui-builder

WORKDIR /ui
COPY moat/ui/package.json moat/ui/package-lock.json ./
RUN npm ci
COPY moat/ui/ ./
RUN npm run build

FROM python:3.12-slim-bookworm

# Set default OPA version (can be overridden at build time)
ARG OPA_VERSION=1.7.1

ENV CONFIG_FILE_PATH=/app/moat/config/config.yaml
ENV PYTHONPATH=/app/moat/src
ENV FLASK_APP=moat.src.app
ENV OPA_VERSION=$OPA_VERSION

# Create non-root user with UID 1000
RUN groupadd -g 1000 appuser && \
    useradd -u 1000 -g appuser -s /bin/bash -m appuser

RUN mkdir -p /app/moat
WORKDIR /app/moat

# Install Deps
# the OPA binary for the image's architecture (amd64 or arm64); the policy evaluator runs it
RUN apt-get update && apt-get install -y curl libexpat1 && \
    curl -L -o /usr/local/bin/opa https://github.com/open-policy-agent/opa/releases/download/v${OPA_VERSION}/opa_linux_$(dpkg --print-architecture)_static && \
    chmod 755 /usr/local/bin/opa && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

# Copy requirements file and install dependencies
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy the application code
COPY moat/ /app/moat/

# Copy the UI assets built in the ui-builder stage
COPY --from=ui-builder /ui/static /app/moat/ui/static

# Copy the default policies
COPY opa/ /app/opa

# Copy the entrypoint script
COPY entrypoint.sh /app/
RUN chmod +x /app/entrypoint.sh

# copy the version.txt
COPY version.txt /app/moat/

# Expose the port the app runs on
EXPOSE 8000

# where the worker writes bundles; owned by appuser so a fresh named volume mounted here is writable
RUN mkdir -p /opt/moat/bundles && chown appuser:appuser /opt/moat/bundles

# Switch to non-root user
USER appuser

# Set the entrypoint script
ENTRYPOINT ["/app/entrypoint.sh"]

# Default command (start the server)
CMD ["start-server"]
