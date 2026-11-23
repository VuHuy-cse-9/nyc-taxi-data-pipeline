"""Path helpers used by the batch pipeline."""


def filter_data_path_by_month_year(obj_paths: list[str], month: int, year: int) -> str:
    for path in obj_paths:
        if f"{year}-{month:02d}" in path:
            return path
    raise ValueError(f"No file found for month {month} and year {year}.")
