import numpy as np
import pandas as pd
import pytest

from greengrid.transformation.weather_locations import (
    prepare_candidates,
    cluster_technology,
    build_weather_catalogue,
    validate_catalogue
)


@pytest.fixture
def raw_projects():
    """Synthetic REPD records for transformation testing."""

    return pd.DataFrame({
        "Ref ID": [1, 2, 3, 4, 5, 6],
        "Site Name": [
            "Solar A",
            "Solar B",
            "Solar C",
            "Wind A",
            "Wind B",
            "Offshore A"
        ],
        "Technology Type": [
            "Solar Photovoltaics",
            "Solar Photovoltaics",
            "Solar Photovoltaics",
            "Wind Onshore",
            "Wind Onshore",
            "Wind Offshore"
        ],
        "Development Status (short)": [
            "Operational"
        ] * 6,
        "Installed Capacity (MWelec)": [
            10, 30, 20, 50, 100, 200
        ],
        "Country": [
            "England ",
            "England",
            "England",
            "Scotland",
            "Scotland",
            "England"
        ],
        "Region": [
            "South West ",
            "South West",
            "Eastern",
            "Scotland",
            "Scotland",
            "Offshore"
        ],
        "X-coordinate": [
            250000,
            260000,
            550000,
            300000,
            320000,
            600000
        ],
        "Y-coordinate": [
            100000,
            110000,
            250000,
            700000,
            720000,
            400000
        ],
        "Operational": [
            "01/01/2020"
        ] * 6
    })


@pytest.fixture
def target_technologies():
    return [
        "Solar Photovoltaics",
        "Wind Onshore",
        "Wind Offshore"
    ]


@pytest.fixture
def candidates(raw_projects, target_technologies):
    return prepare_candidates(
        df=raw_projects,
        target_technologies=target_technologies,
        historical_start="2025-01-01"
    )


@pytest.fixture
def sampling_config():
    return {
        "random_state": 42,
        "n_init": 10,
        "clusters": {
            "Solar Photovoltaics": 2,
            "Wind Onshore": 1,
            "Wind Offshore": 1
        }
    }


# 1. Candidate preparation tests.

def test_prepare_candidates(candidates):
    assert len(candidates) == 6
    assert candidates["project_id"].is_unique
    assert candidates["capacity_mw"].sum() == 410


def test_country_whitespace_normalisation(candidates):
    assert "England " not in candidates["country"].values
    assert (candidates["country"] == "England").sum() == 4


def test_region_whitespace_normalisation(candidates):
    assert "South West " not in candidates["region"].values


def test_coordinate_transformation(candidates):
    assert candidates["latitude"].between(48, 62).all()
    assert candidates["longitude"].between(-12, 5).all()


def test_exact_duplicate_removal(
    raw_projects,
    target_technologies
):
    duplicated = pd.concat(
        [raw_projects, raw_projects.iloc[[0]]],
        ignore_index=True
    )

    result = prepare_candidates(
        duplicated,
        target_technologies,
        "2025-01-01"
    )

    assert len(result) == 6


def test_conflicting_project_ids(
    raw_projects,
    target_technologies
):
    raw_projects.loc[1, "Ref ID"] = 1

    with pytest.raises(
        ValueError,
        match="conflicting project IDs"
    ):
        prepare_candidates(
            raw_projects,
            target_technologies,
            "2025-01-01"
        )


def test_future_project_exclusion(
    raw_projects,
    target_technologies
):
    raw_projects.loc[0, "Operational"] = "01/06/2025"

    result = prepare_candidates(
        raw_projects,
        target_technologies,
        "2025-01-01"
    )

    assert len(result) == 5
    assert 1 not in result["project_id"].values


def test_invalid_operational_date(
    raw_projects,
    target_technologies
):
    raw_projects.loc[0, "Operational"] = "invalid-date"

    result = prepare_candidates(
        raw_projects,
        target_technologies,
        "2025-01-01"
    )

    assert 1 not in result["project_id"].values


def test_non_operational_project_exclusion(
    raw_projects,
    target_technologies
):
    raw_projects.loc[
        0, "Development Status (short)"
    ] = "Awaiting Construction"

    result = prepare_candidates(
        raw_projects,
        target_technologies,
        "2025-01-01"
    )

    assert 1 not in result["project_id"].values


def test_northern_ireland_exclusion(
    raw_projects,
    target_technologies
):
    raw_projects.loc[0, "Country"] = "Northern Ireland"

    result = prepare_candidates(
        raw_projects,
        target_technologies,
        "2025-01-01"
    )

    assert 1 not in result["project_id"].values


def test_missing_coordinate_exclusion(
    raw_projects,
    target_technologies
):
    raw_projects.loc[0, "X-coordinate"] = np.nan

    result = prepare_candidates(
        raw_projects,
        target_technologies,
        "2025-01-01"
    )

    assert 1 not in result["project_id"].values


def test_invalid_coordinate_exclusion(
    raw_projects,
    target_technologies
):
    raw_projects.loc[0, "X-coordinate"] = 9999999

    result = prepare_candidates(
        raw_projects,
        target_technologies,
        "2025-01-01"
    )

    assert 1 not in result["project_id"].values


def test_missing_capacity_retained(
    raw_projects,
    target_technologies
):
    raw_projects.loc[
        0, "Installed Capacity (MWelec)"
    ] = np.nan

    result = prepare_candidates(
        raw_projects,
        target_technologies,
        "2025-01-01"
    )

    assert len(result) == 6
    assert result["capacity_mw"].isna().sum() == 1


# 2. Clustering tests.

def test_cluster_count(candidates):
    catalogue, mapping = cluster_technology(
        candidates,
        "Solar Photovoltaics",
        n_clusters=2
    )

    assert len(catalogue) == 2
    assert len(mapping) == 3


def test_capacity_conservation(candidates):
    catalogue, mapping = cluster_technology(
        candidates,
        "Solar Photovoltaics",
        n_clusters=2
    )

    assert catalogue[
        "cluster_capacity_mw"
    ].sum() == pytest.approx(60)

    assert mapping[
        "capacity_mw"
    ].sum() == pytest.approx(60)


def test_capacity_weights(candidates):
    catalogue, _ = cluster_technology(
        candidates,
        "Solar Photovoltaics",
        n_clusters=2
    )

    assert catalogue[
        "technology_capacity_weight"
    ].sum() == pytest.approx(1.0)


def test_capacity_weighted_centre(candidates):
    catalogue, _ = cluster_technology(
        candidates,
        "Wind Onshore",
        n_clusters=1
    )

    expected_easting = (
        300000 * 50 + 320000 * 100
    ) / 150

    expected_northing = (
        700000 * 50 + 720000 * 100
    ) / 150

    assert catalogue.iloc[0][
        "centre_easting"
    ] == pytest.approx(expected_easting)

    assert catalogue.iloc[0][
        "centre_northing"
    ] == pytest.approx(expected_northing)


def test_representative_project_selection(candidates):
    catalogue, _ = cluster_technology(
        candidates,
        "Wind Onshore",
        n_clusters=1
    )

    assert catalogue.iloc[0][
        "representative_project_id"
    ] == 5


def test_representative_coordinates(candidates):
    catalogue, mapping = cluster_technology(
        candidates,
        "Solar Photovoltaics",
        n_clusters=2
    )

    for _, cluster in catalogue.iterrows():
        representative = mapping[
            mapping["project_id"].eq(
                cluster["representative_project_id"]
            )
        ].iloc[0]

        assert representative["cluster_id"] == (
            cluster["cluster_id"]
        )

        assert representative["latitude"] == (
            cluster["latitude"]
        )

        assert representative["longitude"] == (
            cluster["longitude"]
        )


def test_missing_capacity_excluded_from_clustering(
    candidates
):
    candidates.loc[
        candidates["project_id"].eq(1),
        "capacity_mw"
    ] = np.nan

    _, mapping = cluster_technology(
        candidates,
        "Solar Photovoltaics",
        n_clusters=1
    )

    assert len(mapping) == 2
    assert 1 not in mapping["project_id"].values


def test_non_positive_capacity_exclusion(candidates):
    candidates.loc[
        candidates["project_id"].eq(1),
        "capacity_mw"
    ] = 0

    _, mapping = cluster_technology(
        candidates,
        "Solar Photovoltaics",
        n_clusters=1
    )

    assert 1 not in mapping["project_id"].values


def test_invalid_cluster_count(candidates):
    with pytest.raises(
        ValueError,
        match="must be positive"
    ):
        cluster_technology(
            candidates,
            "Solar Photovoltaics",
            n_clusters=0
        )


def test_insufficient_unique_locations(candidates):
    with pytest.raises(
        ValueError,
        match="insufficient unique"
    ):
        cluster_technology(
            candidates,
            "Solar Photovoltaics",
            n_clusters=10
        )


def test_unsupported_technology(candidates):
    with pytest.raises(
        ValueError,
        match="Unsupported technology"
    ):
        cluster_technology(
            candidates,
            "Hydrogen",
            n_clusters=1
        )


def test_clustering_reproducibility(candidates):
    catalogue_a, mapping_a = cluster_technology(
        candidates,
        "Solar Photovoltaics",
        n_clusters=2
    )

    catalogue_b, mapping_b = cluster_technology(
        candidates.sample(
            frac=1,
            random_state=99
        ),
        "Solar Photovoltaics",
        n_clusters=2
    )

    pd.testing.assert_frame_equal(
        catalogue_a,
        catalogue_b
    )

    pd.testing.assert_frame_equal(
        mapping_a,
        mapping_b
    )


def test_distance_calculation(candidates):
    catalogue, mapping = cluster_technology(
        candidates,
        "Wind Onshore",
        n_clusters=1
    )

    expected_distance = np.sqrt(
        20000 ** 2 + 20000 ** 2
    ) / 1000

    assert catalogue.iloc[0][
        "max_distance_km"
    ] == pytest.approx(expected_distance)

    assert catalogue.iloc[0][
        "weighted_mean_distance_km"
    ] == pytest.approx(expected_distance / 3)

    assert (
        mapping["distance_to_representative_km"] >= 0
    ).all()


# 3. Catalogue validation tests.

def test_complete_catalogue(
    candidates,
    sampling_config
):
    catalogue, mapping = build_weather_catalogue(
        candidates,
        sampling_config
    )

    assert len(catalogue) == 4
    assert len(mapping) == 6

    validate_catalogue(
        candidates,
        catalogue,
        mapping,
        sampling_config
    )


def test_duplicate_cluster_rejection(
    candidates,
    sampling_config
):
    catalogue, mapping = build_weather_catalogue(
        candidates,
        sampling_config
    )

    catalogue.loc[1, "cluster_id"] = (
        catalogue.loc[0, "cluster_id"]
    )

    with pytest.raises(
        ValueError,
        match="Duplicate cluster identifiers"
    ):
        validate_catalogue(
            candidates,
            catalogue,
            mapping,
            sampling_config
        )


def test_duplicate_project_mapping_rejection(
    candidates,
    sampling_config
):
    catalogue, mapping = build_weather_catalogue(
        candidates,
        sampling_config
    )

    mapping = pd.concat(
        [mapping, mapping.iloc[[0]]],
        ignore_index=True
    )

    with pytest.raises(
        ValueError,
        match="multiple clusters"
    ):
        validate_catalogue(
            candidates,
            catalogue,
            mapping,
            sampling_config
        )


def test_missing_project_mapping_rejection(
    candidates,
    sampling_config
):
    catalogue, mapping = build_weather_catalogue(
        candidates,
        sampling_config
    )

    mapping = mapping.iloc[1:].copy()

    with pytest.raises(
        ValueError,
        match="does not match eligible candidates"
    ):
        validate_catalogue(
            candidates,
            catalogue,
            mapping,
            sampling_config
        )


def test_capacity_mismatch_rejection(
    candidates,
    sampling_config
):
    catalogue, mapping = build_weather_catalogue(
        candidates,
        sampling_config
    )

    catalogue.loc[0, "cluster_capacity_mw"] = (
    catalogue["cluster_capacity_mw"].astype(float).iloc[0] + 10.0
)

    with pytest.raises(
        ValueError,
        match="capacity was not conserved"
    ):
        validate_catalogue(
            candidates,
            catalogue,
            mapping,
            sampling_config
        )


def test_invalid_capacity_weights(
    candidates,
    sampling_config
):
    catalogue, mapping = build_weather_catalogue(
        candidates,
        sampling_config
    )

    catalogue.loc[
        0, "technology_capacity_weight"
    ] = 0

    with pytest.raises(
        ValueError,
        match="Invalid capacity weights"
    ):
        validate_catalogue(
            candidates,
            catalogue,
            mapping,
            sampling_config
        )


def test_invalid_representative_coordinates(
    candidates,
    sampling_config
):
    catalogue, mapping = build_weather_catalogue(
        candidates,
        sampling_config
    )

    catalogue.loc[0, "latitude"] = 90

    with pytest.raises(
        ValueError,
        match="Invalid representative coordinates"
    ):
        validate_catalogue(
            candidates,
            catalogue,
            mapping,
            sampling_config
        )