# OPTIMIZED multistage build (compare with Dockerfile.baseline).
#
# Optimizations applied:
# 1. slim base image        - drops compilers/docs from the ~1GB full image
# 2. multistage             - dependencies are installed in a builder stage;
#                             the final stage copies only site-packages,
#                             leaving pip's working artifacts behind
# 3. --no-cache-dir         - no pip download cache baked into layers
# 4. runtime-only deps      - pytest excluded (requirements-runtime.txt)
# 5. explicit COPY list     - only src/ and config/ enter the image;
#                             .dockerignore guards against data/ and .venv
# Measured result: see docs (README) - baseline vs optimized size.

FROM python:3.12-slim AS builder
COPY requirements-runtime.txt .
RUN pip install --no-cache-dir --prefix=/install -r requirements-runtime.txt

FROM python:3.12-slim
COPY --from=builder /install /usr/local
WORKDIR /app
COPY src/ src/
COPY config/ config/
ENV PYTHONPATH=/app/src
CMD ["python", "-m", "swiftroute_gen.generate_all"]
