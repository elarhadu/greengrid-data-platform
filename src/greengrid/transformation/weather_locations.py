import logging

import numpy as np
import pandas as pd

from pyproj import Transformer
from sklearn.cluster import KMeans

from greengrid.utils.config import ROOT_DIR, load_config


logger = logging.getLogger(__name__)


TECHNOLOGY_PREFIXES = {
    "Solar Photovoltaics": "SOL",
    "Wind Onshore": "WON",
    "Wind Offshore": "WOF"
}


def prepare_candidates(
    df: pd.DataFrame,
    target_technologies: list[str],
    historical_start: str,
    source_crs: str = "EPSG:27700",
    target_crs: str = "EPSG:4326"
) -> pd.DataFrame:
    """Prepare eligible historical renewable project locations."""

    candidates = df.drop_duplicates().copy()

    # Standardise categorical fields.
    categorical_columns = [
        "Country",
        "Region",
        "Technology Type",
        "Development Status (short)"
    ]

    for column in categorical_columns:
        cleaned = (
            candidates[column]
            .astype("string")
            .str.strip()
        )

        candidates[column] = cleaned.mask(
            cleaned.eq("")
        )

    # Select target operational technologies.
    candidates = candidates[
        candidates["Technology Type"].isin(
            target_technologies
        )
        & candidates["Development Status (short)"].eq(
            "Operational"
        )
        & candidates["Country"].isin(
            ["England", "Scotland", "Wales"]
        )
    ].copy()

    # Standardise numerical fields.
    numeric_columns = [
        "Installed Capacity (MWelec)",
        "X-coordinate",
        "Y-coordinate"
    ]

    for column in numeric_columns:
        cleaned = (
            candidates[column]
            .astype("string")
            .str.strip()
            .str.replace(",", "", regex=False)
        )

        converted = pd.to_numeric(
            cleaned,
            errors="coerce"
        )

        candidates[column] = converted.where(
            np.isfinite(converted)
        )

    # Parse operational dates.
    candidates["operational_date"] = pd.to_datetime(
        candidates["Operational"]
        .astype("string")
        .str.strip(),
        format="%d/%m/%Y",
        errors="coerce"
    )

    candidates = candidates[
        candidates["operational_date"]
        <= pd.Timestamp(historical_start)
    ].copy()

    # Apply preliminary coordinate screening.
    candidates = candidates[
        candidates["X-coordinate"].between(
            -200000, 1000000
        )
        & candidates["Y-coordinate"].between(
            -100000, 1500000
        )
    ].copy()

    # Transform British National Grid coordinates.
    transformer = Transformer.from_crs(
        source_crs,
        target_crs,
        always_xy=True
    )

    longitude, latitude = transformer.transform(
        candidates["X-coordinate"].to_numpy(
            dtype=float
        ),
        candidates["Y-coordinate"].to_numpy(
            dtype=float
        )
    )

    candidates["longitude"] = longitude
    candidates["latitude"] = latitude

    candidates = candidates[
        candidates["latitude"].between(48, 62)
        & candidates["longitude"].between(-12, 5)
    ].copy()

    # Validate project identifiers.
    if candidates["Ref ID"].isna().any():
        raise ValueError(
            "Historical candidates contain missing project IDs."
        )

    if candidates["Ref ID"].duplicated().any():
        raise ValueError(
            "Historical candidates contain conflicting project IDs."
        )

    candidates = candidates.rename(
        columns={
            "Ref ID": "project_id",
            "Site Name": "site_name",
            "Technology Type": "technology",
            "Installed Capacity (MWelec)": "capacity_mw",
            "X-coordinate": "easting",
            "Y-coordinate": "northing",
            "Country": "country",
            "Region": "region"
        }
    )

    candidates = candidates[
        [
            "project_id",
            "site_name",
            "technology",
            "capacity_mw",
            "country",
            "region",
            "operational_date",
            "easting",
            "northing",
            "latitude",
            "longitude"
        ]
    ]

    candidates = (
        candidates
        .sort_values("project_id")
        .reset_index(drop=True)
    )

    logger.info(
        "Prepared %s historical weather candidates.",
        len(candidates)
    )

    return candidates


def cluster_technology(
    projects: pd.DataFrame,
    technology: str,
    n_clusters: int,
    random_state: int = 42,
    n_init: int = 20
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Create capacity-weighted clusters for one technology."""

    if technology not in TECHNOLOGY_PREFIXES:
        raise ValueError(
            f"Unsupported technology: {technology}"
        )

    if n_clusters <= 0:
        raise ValueError(
            "Number of clusters must be positive."
        )

    eligible = projects[
        projects["technology"].eq(technology)
        & projects["capacity_mw"].gt(0)
        & np.isfinite(projects["capacity_mw"])
    ].copy()

    eligible = (
        eligible
        .sort_values("project_id")
        .reset_index(drop=True)
    )

    coordinates = eligible[
        ["easting", "northing"]
    ].to_numpy(dtype=float)

    capacities = eligible[
        "capacity_mw"
    ].to_numpy(dtype=float)

    if not np.isfinite(coordinates).all():
        raise ValueError(
            "Clustering coordinates must be finite."
        )

    unique_coordinates = np.unique(
        coordinates,
        axis=0
    )

    if len(unique_coordinates) < n_clusters:
        raise ValueError(
            f"{technology} has insufficient unique "
            f"locations for {n_clusters} clusters."
        )

    model = KMeans(
        n_clusters=n_clusters,
        random_state=random_state,
        n_init=n_init
    )

    model.fit(
        coordinates,
        sample_weight=capacities
    )

    eligible["cluster_label"] = model.labels_

    if eligible["cluster_label"].nunique() != n_clusters:
        raise ValueError(
            f"Unable to create {n_clusters} non-empty clusters."
        )

    technology_capacity = float(capacities.sum())

    cluster_records = []
    mapping_frames = []

    # Order cluster centres geographically for stable IDs.
    ordered_labels = sorted(
        range(n_clusters),
        key=lambda label: (
            model.cluster_centers_[label][0],
            model.cluster_centers_[label][1]
        )
    )

    prefix = TECHNOLOGY_PREFIXES[technology]

    for cluster_number, label in enumerate(
        ordered_labels,
        start=1
    ):
        cluster_id = (
            f"{prefix}-{cluster_number:03d}"
        )

        members = eligible[
            eligible["cluster_label"].eq(label)
        ].copy()

        centre = model.cluster_centers_[label]

        member_coordinates = members[
            ["easting", "northing"]
        ].to_numpy(dtype=float)

        # Select an actual project nearest the cluster centre.
        centre_distances = np.linalg.norm(
            member_coordinates - centre,
            axis=1
        )

        representative_position = int(
            np.argmin(centre_distances)
        )

        representative = members.iloc[
            representative_position
        ]

        representative_coordinates = (
            member_coordinates[
                representative_position
            ]
        )

        # Measure distance to the selected weather location.
        distances_km = np.linalg.norm(
            member_coordinates
            - representative_coordinates,
            axis=1
        ) / 1000

        cluster_capacity = float(
            members["capacity_mw"].sum()
        )

        weighted_mean_distance = float(
            np.average(
                distances_km,
                weights=members[
                    "capacity_mw"
                ].to_numpy(dtype=float)
            )
        )

        cluster_records.append(
            {
                "cluster_id": cluster_id,
                "technology": technology,
                "representative_project_id":
                    representative["project_id"],
                "representative_site_name":
                    representative["site_name"],
                "country": representative["country"],
                "region": representative["region"],
                "latitude": representative["latitude"],
                "longitude": representative["longitude"],
                "centre_easting": float(centre[0]),
                "centre_northing": float(centre[1]),
                "project_count": len(members),
                "cluster_capacity_mw": cluster_capacity,
                "technology_capacity_weight":
                    cluster_capacity / technology_capacity,
                "mean_distance_km":
                    float(distances_km.mean()),
                "weighted_mean_distance_km":
                    weighted_mean_distance,
                "max_distance_km":
                    float(distances_km.max())
            }
        )

        members["cluster_id"] = cluster_id

        members["representative_project_id"] = (
            representative["project_id"]
        )

        members["distance_to_representative_km"] = (
            distances_km
        )

        members = members.drop(
            columns=["cluster_label"]
        )

        mapping_frames.append(members)

    catalogue = pd.DataFrame(cluster_records)

    mapping = pd.concat(
        mapping_frames,
        ignore_index=True
    )

    logger.info(
        "%s: %s projects assigned to %s clusters.",
        technology,
        len(mapping),
        len(catalogue)
    )

    return catalogue, mapping


def build_weather_catalogue(
    candidates: pd.DataFrame,
    sampling_config: dict
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Build weather clusters across all configured technologies."""

    catalogues = []
    mappings = []

    for technology, n_clusters in (
        sampling_config["clusters"].items()
    ):
        catalogue, mapping = cluster_technology(
            projects=candidates,
            technology=technology,
            n_clusters=n_clusters,
            random_state=sampling_config["random_state"],
            n_init=sampling_config["n_init"]
        )

        catalogues.append(catalogue)
        mappings.append(mapping)

    weather_catalogue = pd.concat(
        catalogues,
        ignore_index=True
    )

    project_mapping = pd.concat(
        mappings,
        ignore_index=True
    )

    return weather_catalogue, project_mapping


def validate_catalogue(
    candidates: pd.DataFrame,
    catalogue: pd.DataFrame,
    mapping: pd.DataFrame,
    sampling_config: dict
) -> None:
    """Validate cluster coverage and capacity conservation."""

    eligible = candidates[
        candidates["capacity_mw"].gt(0)
        & np.isfinite(candidates["capacity_mw"])
    ]

    expected_clusters = sum(
        sampling_config["clusters"].values()
    )

    if len(catalogue) != expected_clusters:
        raise ValueError(
            "Unexpected number of weather clusters."
        )

    if catalogue["cluster_id"].duplicated().any():
        raise ValueError(
            "Duplicate cluster identifiers detected."
        )

    if mapping["project_id"].duplicated().any():
        raise ValueError(
            "Projects assigned to multiple clusters."
        )

    if set(mapping["project_id"]) != set(
        eligible["project_id"]
    ):
        raise ValueError(
            "Project mapping does not match eligible candidates."
        )

    if not mapping["cluster_id"].isin(
        catalogue["cluster_id"]
    ).all():
        raise ValueError(
            "Mapping contains unknown cluster identifiers."
        )

    if not np.isclose(
        eligible["capacity_mw"].sum(),
        catalogue["cluster_capacity_mw"].sum(),
        rtol=0,
        atol=1e-6
    ):
        raise ValueError(
            "Installed capacity was not conserved."
        )

    for technology, expected_count in (
        sampling_config["clusters"].items()
    ):
        technology_clusters = catalogue[
            catalogue["technology"].eq(technology)
        ]

        if len(technology_clusters) != expected_count:
            raise ValueError(
                f"Incorrect cluster count for {technology}."
            )

        weight_sum = technology_clusters[
            "technology_capacity_weight"
        ].sum()

        if not np.isclose(weight_sum, 1.0):
            raise ValueError(
                f"Invalid capacity weights for {technology}."
            )

    # Validate individual cluster totals.
    mapping_summary = mapping.groupby(
        "cluster_id"
    ).agg(
        mapped_projects=("project_id", "count"),
        mapped_capacity=("capacity_mw", "sum")
    )

    comparison = catalogue.merge(
        mapping_summary,
        left_on="cluster_id",
        right_index=True,
        how="left",
        validate="one_to_one"
    )

    if not comparison["project_count"].eq(
        comparison["mapped_projects"]
    ).all():
        raise ValueError(
            "Cluster project counts do not match mapping."
        )

    if not np.allclose(
        comparison["cluster_capacity_mw"],
        comparison["mapped_capacity"],
        rtol=0,
        atol=1e-6
    ):
        raise ValueError(
            "Individual cluster capacities do not match mapping."
        )

    valid_coordinates = (
        catalogue["latitude"].between(48, 62)
        & catalogue["longitude"].between(-12, 5)
    )

    if not valid_coordinates.all():
        raise ValueError(
            "Invalid representative coordinates."
        )

    logger.info(
        "Weather catalogue validation passed."
    )


def generate_weather_locations() -> tuple[
    pd.DataFrame,
    pd.DataFrame,
    pd.DataFrame
]:
    """Generate and persist the weather location catalogue."""

    config = load_config()["sources"]

    repd_config = config["repd"]
    weather_config = config["weather"]

    source_path = (
        ROOT_DIR
        / repd_config["raw_directory"]
        / repd_config["filename"]
    )

    df = pd.read_csv(
        source_path,
        encoding=repd_config["encoding"],
        low_memory=False
    )

    candidates = prepare_candidates(
        df=df,
        target_technologies=repd_config[
            "target_technologies"
        ],
        historical_start=weather_config[
            "historical"
        ]["start_date"],
        source_crs=weather_config[
            "coordinates"
        ]["source_crs"],
        target_crs=weather_config[
            "coordinates"
        ]["target_crs"]
    )

    catalogue, mapping = build_weather_catalogue(
        candidates,
        weather_config["sampling"]
    )

    validate_catalogue(
        candidates,
        catalogue,
        mapping,
        weather_config["sampling"]
    )

    output_directory = (
        ROOT_DIR
        / weather_config["location_directory"]
    )

    output_directory.mkdir(
        parents=True,
        exist_ok=True
    )

    candidates.to_csv(
        output_directory / "weather_candidates.csv",
        index=False
    )

    catalogue.to_csv(
        output_directory / "weather_locations.csv",
        index=False
    )

    mapping.to_csv(
        output_directory / "project_cluster_mapping.csv",
        index=False
    )

    logger.info(
        "Weather catalogue saved to %s",
        output_directory
    )

    return candidates, catalogue, mapping