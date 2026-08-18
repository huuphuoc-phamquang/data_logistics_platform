# SwiftRoute Data Generator

Synthetic data generator simulating a UK parcel delivery network — see
[`../docs/generator_usage.md`](../docs/generator_usage.md) for business
domain, deployment diagram, repo structure, and full usage instructions.

```bash
# infrastructure (MinIO)
docker compose up -d

# generate everything + upload to MinIO
docker compose run --rm generator
```
