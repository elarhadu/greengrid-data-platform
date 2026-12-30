from pathlib import Path

import yaml


ROOT_DIR = Path(__file__).resolve().parents[3]

CONFIG_PATH = ROOT_DIR / "config" / "settings.yaml"


def load_config() -> dict:
    """Load project configuration."""

    if not CONFIG_PATH.exists():
        raise FileNotFoundError(
            f"Configuration file not found: {CONFIG_PATH}"
        )

    with CONFIG_PATH.open("r", encoding="utf-8") as file:
        config = yaml.safe_load(file)

    return config