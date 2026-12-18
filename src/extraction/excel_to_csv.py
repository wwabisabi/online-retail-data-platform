
from pathlib import Path
import csv

from openpyxl import load_workbook


PROJECT_ROOT = Path(__file__).resolve().parents[2]

SOURCE_FILE = PROJECT_ROOT / "data/raw/online_retail_II.xlsx"
OUTPUT_DIR = PROJECT_ROOT / "data/interim/extracted"

SHEETS = {
    "Year 2009-2010": "year_2009_2010.csv",
    "Year 2010-2011": "year_2010_2011.csv",
}

TECHNICAL_COLUMNS = ["source_sheet", "source_row"]

EXPECTED_ROWS = {
    "Year 2009-2010": 525_461,
    "Year 2010-2011": 541_910,
}


def extract_sheet(workbook, sheet_name: str, output_file: Path) -> int:
    """Extract one Excel sheet into CSV without cleaning source data."""

    worksheet = workbook[sheet_name]

    with output_file.open(
        "w",
        newline="",
        encoding="utf-8-sig",
    ) as file:
        writer = csv.writer(file)

        headers = [
            cell.value
            for cell in next(
                worksheet.iter_rows(min_row=1, max_row=1)
            )
        ]

        writer.writerow(headers + TECHNICAL_COLUMNS)

        row_count = 0

        for row_number, row in enumerate(
            worksheet.iter_rows(min_row=2, values_only=True),
            start=2,
        ):
            writer.writerow(
                list(row) + [sheet_name, row_number]
            )
            row_count += 1

    return row_count


def extract_to_csv() -> dict[str, int]:
    """Extract both source sheets and validate their row counts."""

    if not SOURCE_FILE.exists():
        raise FileNotFoundError(
            f"Source Excel file not found: {SOURCE_FILE}"
        )

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    workbook = load_workbook(
        SOURCE_FILE,
        read_only=True,
        data_only=True,
    )

    extracted_counts = {}

    try:
        for sheet_name, filename in SHEETS.items():
            output_file = OUTPUT_DIR / filename

            row_count = extract_sheet(
                workbook,
                sheet_name,
                output_file,
            )

            expected = EXPECTED_ROWS[sheet_name]

            if row_count != expected:
                raise ValueError(
                    f"{sheet_name}: expected {expected:,} rows, "
                    f"got {row_count:,}"
                )

            extracted_counts[filename] = row_count

            print(
                f"{sheet_name}: {row_count:,} rows extracted"
            )

    finally:
        workbook.close()

    return extracted_counts


def main():
    extract_to_csv()


if __name__ == "__main__":
    main()
