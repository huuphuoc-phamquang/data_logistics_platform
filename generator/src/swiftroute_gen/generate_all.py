"""Run the full generation chain in dependency order, then the evidence
steps. This is the container entrypoint.

Order matters (see docs/02_data_generator_offline.md §5):
    carriers/routes/weather -> traffic (ground truth) -> shipments (labels)
    -> quality report -> optional upload to the MinIO source system
        (enabled by setting UPLOAD_TO_SOURCE=1, requires MinIO reachable).
"""

import os

from swiftroute_gen.offline import carriers, routes, weather_events, shipments
from swiftroute_gen.streaming import traffic
from swiftroute_gen import quality_report


def main() -> None:
    for step in (carriers, routes, weather_events, traffic, shipments, quality_report):
        print(f"\n=== {step.__name__} ===")
        step.main()

    if os.environ.get("UPLOAD_TO_SOURCE") == "1":
        from swiftroute_gen import load_to_source
        print("\n=== load_to_source ===")
        load_to_source.main()


if __name__ == "__main__":
    main()
