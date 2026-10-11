from pathlib import Path


FLINK_CONTAINER_JARS = Path("/opt/flink/usrlib")
if FLINK_CONTAINER_JARS.is_dir():
    JARS_PATH = str(FLINK_CONTAINER_JARS)
else:
    REPOSITORY_ROOT = Path(__file__).resolve().parents[3]
    JARS_PATH = str(REPOSITORY_ROOT / "assets" / "jars")
