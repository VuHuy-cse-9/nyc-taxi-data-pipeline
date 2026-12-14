from configs.config import settings
from validate.common import run_validation_job


def main() -> None:
    run_validation_job(settings.yellow_taxi_dataset_name)


if __name__ == "__main__":
    main()
