import logging

import pandas as pd

from greengrid.transformation.weather_locations import (
    generate_weather_locations
)


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)


candidates, catalogue, mapping = (
    generate_weather_locations()
)


# 1. Candidate population.

print("\n--- WEATHER CANDIDATE POPULATION ---")

print("Total candidate projects:", len(candidates))

print(
    "Projects with missing capacity:",
    candidates["capacity_mw"].isna().sum()
)

print("Clustered projects:", len(mapping))

print(
    "Excluded projects:",
    len(candidates) - len(mapping)
)

print(
    "Total clustered capacity:",
    round(mapping["capacity_mw"].sum(), 2),
    "MW"
)


# 2. Weather location catalogue.

print("\n--- WEATHER LOCATION CATALOGUE ---")

display_columns = [
    "cluster_id",
    "representative_site_name",
    "latitude",
    "longitude",
    "project_count",
    "cluster_capacity_mw",
    "technology_capacity_weight",
    "weighted_mean_distance_km",
    "max_distance_km"
]

print(
    catalogue[display_columns]
    .round(4)
    .to_string(index=False)
)


# 3. Technology-level summary.

print("\n--- TECHNOLOGY CLUSTER SUMMARY ---")

technology_summary = (
    catalogue.groupby("technology")
    .agg(
        cluster_count=("cluster_id", "count"),
        represented_projects=("project_count", "sum"),
        total_capacity_mw=("cluster_capacity_mw", "sum"),
        capacity_weight_sum=(
            "technology_capacity_weight",
            "sum"
        ),
        largest_cluster_mw=(
            "cluster_capacity_mw",
            "max"
        ),
        maximum_distance_km=(
            "max_distance_km",
            "max"
        )
    )
)

print(
    technology_summary.round(4).to_string()
)


# 4. Distance distribution.

print("\n--- PROJECT DISTANCE DISTRIBUTION ---")

distance_summary = (
    mapping.groupby("technology")[
        "distance_to_representative_km"
    ]
    .describe(
        percentiles=[0.5, 0.75, 0.90, 0.95, 0.99]
    )
)

print(
    distance_summary.round(2).to_string()
)


# 5. Capacity-weighted geographical coverage.

print("\n--- CAPACITY-WEIGHTED DISTANCE ---")

for technology, group in mapping.groupby(
    "technology"
):
    weighted_distance = (
        (
            group["distance_to_representative_km"]
            * group["capacity_mw"]
        ).sum()
        / group["capacity_mw"].sum()
    )

    print(
        f"{technology}: "
        f"{weighted_distance:.2f} km"
    )


# 6. Identify geographically dispersed clusters.

print("\n--- CLUSTERS REQUIRING DISTANCE REVIEW ---")

largest_distances = (
    catalogue.sort_values(
        "max_distance_km",
        ascending=False
    )
    .head(10)
)

print(
    largest_distances[
        [
            "cluster_id",
            "technology",
            "representative_site_name",
            "project_count",
            "weighted_mean_distance_km",
            "max_distance_km"
        ]
    ].round(2).to_string(index=False)
)


# 7. Identify shared representative locations.

print("\n--- UNIQUE WEATHER EXTRACTION LOCATIONS ---")

unique_locations = catalogue[
    ["latitude", "longitude"]
].drop_duplicates()

print("Total weather clusters:", len(catalogue))

print(
    "Unique extraction locations:",
    len(unique_locations)
)


# 8. Inspect project-to-cluster mapping.

print("\n--- PROJECT CLUSTER MAPPING SAMPLE ---")

print(
    mapping[
        [
            "project_id",
            "site_name",
            "technology",
            "capacity_mw",
            "cluster_id",
            "distance_to_representative_km"
        ]
    ].head(10).round(2).to_string(index=False)
)


print("\n--- WEATHER LOCATION SAMPLING COMPLETE ---")