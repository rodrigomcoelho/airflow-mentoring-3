from airflow.sdk import Asset

DATASET_ROOT = "/opt/airflow/data"

# LINX_DATASET_RAW = Asset(uri=f"{DATASET_ROOT}/raw_linx.csv")

LINX_DATASET_RAW = Asset(uri="rawLinx")
LINX_DATASET_TRUSTED = Asset(uri="trustedLinx")
POKEAPI_DATASET_TRUSTED = Asset(uri="trustedPokeApi")
SCOOBYDB_DATASET_TRUSTED = Asset(uri="trustedScoobydb")
