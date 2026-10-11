from configs.config import settings
from validate.common import run_validation_job


def main() -> None:
    run_validation_job(
        settings.fhvhv_dataset_name,
        require_passenger_count=False,
    )


if __name__ == "__main__":
    main()
