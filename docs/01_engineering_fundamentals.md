# 01. Engineering Fundamentals — Docker & Docker Compose (rubric rows 3-4)

**Result: 2.59 GB → 873 MB (-66%)**, measured with `docker images` after building both Dockerfiles from the same source tree.

| Image | Dockerfile | Size |
|---|---|---|
| `swiftroute-gen:baseline` | [`Dockerfile.baseline`](../generator/Dockerfile.baseline) | 2.59 GB |
| `swiftroute-gen:optimized` | [`Dockerfile`](../generator/Dockerfile) | 873 MB |

The baseline is retained for reproducible comparison:
`docker build -f Dockerfile.baseline -t swiftroute-gen:baseline .`

Every component in this repo (generator, Airflow, Spark+Trino, Kafka+Flink,
DataHub) has its own `docker-compose.*.yml` under `infra/` and `generator/`
- Docker Compose is how the whole stack is brought up, not just the
generator image.

## Optimizations Applied

1. **Slim Base Image** - `python:3.12-slim` instead of `python:3.12`. Avoids unnecessary compilers, headers, and docs (~900 MB). All dependencies install from prebuilt wheels.
2. **Multistage Build** - Dependencies installed in a `builder` stage with `pip install --prefix=/install`. The final runtime image copies only site-packages.
3. **`--no-cache-dir`** - Prevents caching pip wheel downloads into the image layer.
4. **Runtime-Only Dependencies** - Uses [`requirements-runtime.txt`](../generator/requirements-runtime.txt), excluding test tooling (`pytest`).
5. **Explicit COPY & `.dockerignore`** - Only `src/` and `config/` are included, preventing ingestion of local `data/` and `.venv/`.

## Size Breakdown

The 873 MB footprint is dominated by core Python data libraries (`numpy` + `scipy` + `pandas` + `scikit-learn` + `pyarrow` ≈ 700 MB site-packages).

## Verification

```bash
docker compose run --rm generator          # run generation & upload to MinIO
docker run --rm swiftroute-gen:optimized \
  python -c "from swiftroute_gen.utils import load_config; print(load_config()['random_seed'])"
```
