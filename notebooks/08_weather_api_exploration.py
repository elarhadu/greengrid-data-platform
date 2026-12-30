import json

import numpy as np
import pandas as pd

from pyproj import Geod

from greengrid.utils.config import ROOT_DIR, load_config
from greengrid.utils.http import create_session


config = load_config()["sources"]["weather"]

START_DATE = "2025-01-01"
END_DATE = "2025-01-07"

SAMPLE_CLUSTERS = [
    "SOL-011",
    "WON-006",
    "WOF-007"
]

variables = config["hourly_variables"]

catalogue_path = (
    ROOT_DIR
    / config["location_directory"]
    / "weather_locations.csv"
)

raw_directory = ROOT_DIR / config["raw_directory"]

raw_directory.mkdir(
    parents=True,
    exist_ok=True
)

catalogue = pd.read_csv(catalogue_path)

sample_locations = catalogue[
    catalogue["cluster_id"].isin(SAMPLE_CLUSTERS)
].copy()

if len(sample_locations) != len(SAMPLE_CLUSTERS):
    raise ValueError(
        "One or more sample clusters are missing."
    )

geod = Geod(ellps="WGS84")

expected_timestamps = pd.date_range(
    start=START_DATE,
    end=pd.Timestamp(END_DATE)
    + pd.Timedelta(hours=23),
    freq="h",
    tz="UTC"
)

expected_hours = len(expected_timestamps)

weather_frames = []


# 1. Inspect selected locations.

print("\n--- SAMPLE WEATHER LOCATIONS ---")

print(
    sample_locations[
        [
            "cluster_id",
            "technology",
            "representative_site_name",
            "latitude",
            "longitude",
            "cluster_capacity_mw"
        ]
    ].to_string(index=False)
)

print("\nExpected hours per location:", expected_hours)


# 2. Request historical weather data.

with create_session() as session:

    for _, location in sample_locations.iterrows():

        cluster_id = location["cluster_id"]
        technology = location["technology"]

        print(f"\n--- WEATHER REQUEST: {cluster_id} ---")

        params = {
            "latitude": float(location["latitude"]),
            "longitude": float(location["longitude"]),
            "start_date": START_DATE,
            "end_date": END_DATE,
            "hourly": ",".join(variables),
            "timezone": config["timezone"],
            "models": config["model"],
            "wind_speed_unit": config["wind_speed_unit"],
            "temperature_unit": config["temperature_unit"],
            "precipitation_unit": config["precipitation_unit"],
            "cell_selection": config[
                "cell_selection"
            ][technology]
        }

        if technology == "Wind Offshore":
            params["elevation"] = "nan"

        response = session.get(
            config["url"],
            params=params,
            timeout=config["timeout"]
        )

        print("Request URL:", response.url)
        print("HTTP status:", response.status_code)

        print(
            "Response time:",
            response.elapsed.total_seconds(),
            "seconds"
        )

        print(
            "Content type:",
            response.headers.get("Content-Type")
        )

        if not response.ok:
            print("API error:", response.text)

        response.raise_for_status()

        payload = response.json()

        if not isinstance(payload, dict):
            raise ValueError(
                "Expected a single-location JSON object."
            )

        if payload.get("error"):
            raise ValueError(
                payload.get("reason", "Unknown API error")
            )

        raw_path = (
            raw_directory
            / f"weather_sample_{cluster_id}_20250101.json"
        )

        raw_path.write_bytes(response.content)

        print("Raw response saved:", raw_path)
        print("Response size:", len(response.content), "bytes")


        # 3. Inspect response metadata.

        print("\n--- RESPONSE METADATA ---")

        metadata = {
            key: value
            for key, value in payload.items()
            if key not in ["hourly", "hourly_units"]
        }

        print(json.dumps(metadata, indent=4))

        print("\n--- GRID CELL VALIDATION ---")

        grid_latitude = float(payload["latitude"])
        grid_longitude = float(payload["longitude"])

        _, _, distance_metres = geod.inv(
            float(location["longitude"]),
            float(location["latitude"]),
            grid_longitude,
            grid_latitude
        )

        print(
            "Requested coordinates:",
            location["latitude"],
            location["longitude"]
        )

        print(
            "Returned grid coordinates:",
            grid_latitude,
            grid_longitude
        )

        print(
            "Grid displacement:",
            round(distance_metres / 1000, 2),
            "km"
        )

        print(
            "Cell selection:",
            params["cell_selection"]
        )

        print(
            "UTC offset:",
            payload["utc_offset_seconds"]
        )


        # 4. Validate hourly response structure.

        print("\n--- HOURLY SCHEMA VALIDATION ---")

        hourly = payload["hourly"]
        units = payload["hourly_units"]

        required_fields = ["time", *variables]

        missing_fields = [
            field
            for field in required_fields
            if field not in hourly
        ]

        print("Missing hourly fields:", missing_fields)

        if missing_fields:
            raise ValueError(
                f"Missing hourly fields: {missing_fields}"
            )

        print("\nReturned measurement units:")

        print(
            json.dumps(
                units,
                indent=4,
                ensure_ascii=False
            )
        )

        print("\nHourly array lengths:")

        for field in required_fields:
            print(field, len(hourly[field]))

        lengths = {
            len(hourly[field])
            for field in required_fields
        }

        if lengths != {expected_hours}:
            raise ValueError(
                "Unexpected hourly array lengths."
            )


        # 5. Convert hourly data to a DataFrame.

        weather_df = pd.DataFrame(hourly)

        weather_df["time"] = pd.to_datetime(
            weather_df["time"],
            utc=True,
            errors="coerce"
        )

        weather_df["cluster_id"] = cluster_id
        weather_df["technology"] = technology

        print("\n--- TIMESTAMP VALIDATION ---")

        print("Hourly records:", len(weather_df))

        print(
            "Invalid timestamps:",
            weather_df["time"].isna().sum()
        )

        print(
            "Duplicate timestamps:",
            weather_df["time"].duplicated().sum()
        )

        print(
            "First timestamp:",
            weather_df["time"].min()
        )

        print(
            "Last timestamp:",
            weather_df["time"].max()
        )

        actual_timestamps = pd.DatetimeIndex(
            weather_df["time"]
        )

        missing_timestamps = (
            expected_timestamps.difference(
                actual_timestamps
            )
        )

        unexpected_timestamps = (
            actual_timestamps.difference(
                expected_timestamps
            )
        )

        print(
            "Missing expected timestamps:",
            len(missing_timestamps)
        )

        print(
            "Unexpected timestamps:",
            len(unexpected_timestamps)
        )

        print(
            "Complete ordered hourly coverage:",
            actual_timestamps.equals(
                expected_timestamps
            )
        )


        # 6. Profile numerical weather values.

        print("\n--- WEATHER VALUE VALIDATION ---")

        for variable in variables:

            original = weather_df[variable]

            numeric = pd.to_numeric(
                original,
                errors="coerce"
            )

            invalid = (
                original.notna()
                & numeric.isna()
            )

            non_finite = (
                numeric.notna()
                & ~np.isfinite(numeric)
            )

            weather_df[variable] = numeric.mask(
                non_finite
            )

            print(
                f"{variable}: "
                f"missing={original.isna().sum()}, "
                f"invalid={invalid.sum()}, "
                f"non_finite={non_finite.sum()}"
            )

        print("\n--- WEATHER DESCRIPTIVE STATISTICS ---")

        print(
            weather_df[variables]
            .describe()
            .round(3)
            .to_string()
        )


        # 7. Check preliminary physical ranges.

        print("\n--- PHYSICAL RANGE CHECKS ---")

        non_negative_variables = [
            "precipitation",
            "wind_speed_10m",
            "wind_speed_100m",
            "shortwave_radiation",
            "direct_radiation",
            "diffuse_radiation"
        ]

        for variable in non_negative_variables:

            negative_count = (
                weather_df[variable] < 0
            ).sum()

            print(
                f"{variable} negative values:",
                negative_count
            )

        cloud = weather_df["cloud_cover"]

        invalid_cloud = (
            cloud.notna()
            & ~cloud.between(0, 100)
        )

        print(
            "Invalid cloud cover:",
            invalid_cloud.sum()
        )

        direction = weather_df[
            "wind_direction_100m"
        ]

        invalid_direction = (
            direction.notna()
            & ~direction.between(0, 360)
        )

        print(
            "Invalid wind direction:",
            invalid_direction.sum()
        )

        weather_frames.append(weather_df)


# 8. Combine sample weather records.

combined = pd.concat(
    weather_frames,
    ignore_index=True
)

print("\n--- COMBINED WEATHER SAMPLE ---")

print("Total records:", len(combined))
print("Total columns:", len(combined.columns))

print(
    "Unique clusters:",
    combined["cluster_id"].nunique()
)

print(
    "Duplicate business keys:",
    combined.duplicated(
        subset=["cluster_id", "time"]
    ).sum()
)

print("\nRecords per cluster:")

print(
    combined.groupby("cluster_id")
    .size()
    .to_string()
)

print("\nSample records:")

print(
    combined.head(5).to_string(index=False)
)

print("\n--- WEATHER API EXPLORATION COMPLETE ---")