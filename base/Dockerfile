# ================================
# Stage 1: Build dependencies
# ================================
FROM apache/airflow:2.9.0 AS builder

USER root

# Install build dependencies (will be discarded after build)
RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc \
    g++ \
    make \
    libpq-dev \
    && apt-get clean && rm -rf /var/lib/apt/lists/*

# Copy requirements
COPY base/requirements.txt /tmp/base_requirements.txt
COPY projects/vehicle_counting/requirements.txt /tmp/vehicle_requirements.txt

# Build Python packages in virtualenv
USER airflow
RUN pip install --no-cache-dir \
    -r /tmp/base_requirements.txt \
    -r /tmp/vehicle_requirements.txt

# ================================
# Stage 2: Final runtime image
# ================================
FROM apache/airflow:2.9.0

USER root

# Install only runtime dependencies (smaller, no build tools)
RUN apt-get update && apt-get install -y --no-install-recommends \
    openjdk-17-jre-headless \
    procps \
    libgl1 \
    libglib2.0-0 \
    libpq5 \
    && apt-get clean && rm -rf /var/lib/apt/lists/*

# Java environment
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV PATH="${JAVA_HOME}/bin:${PATH}"

# Copy built Python packages from builder stage (entire virtualenv)
COPY --from=builder /home/airflow/.local /home/airflow/.local
COPY --from=builder /opt/airflow /opt/airflow

# Fix Kafka vendor compatibility issue
USER airflow
RUN sed -i "s|from kafka.vendor.six.moves import range|from six.moves import range|" \
    /home/airflow/.local/lib/python3.*/site-packages/kafka/codec.py 2>/dev/null || true

# Copy project code
COPY --chown=airflow:0 projects/vehicle_counting /opt/airflow/projects/vehicle_counting

# Ensure PATH includes user site-packages
ENV PATH="/home/airflow/.local/bin:${PATH}"