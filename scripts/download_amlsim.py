import argparse
import csv
import sys
import time
from pathlib import Path
from urllib.request import Request, urlopen
from urllib.error import URLError, HTTPError


# --------------------------------------------------
# CONFIGURATION
# --------------------------------------------------

DATASET_NAME = "1Kvertices-100Kedges"

BASE_URL = (
    "https://huggingface.co/dingyiz/AMLSim/resolve/"
    "27951866ae479ea394d9e348c2823401402564f7/"
    f"sample_data/{DATASET_NAME}"
)

PROJECT_ROOT = Path(__file__).resolve().parents[1]

DEFAULT_OUTPUT_DIR = (
    PROJECT_ROOT / "FDS" / DATASET_NAME
)

FILES = [
    "accounts.csv",
    "transactions.csv",
    "alerts.csv",
]

CHUNK_SIZE = 1024 * 1024  # 1 MB
MAX_RETRIES = 3


# --------------------------------------------------
# DOWNLOAD FUNCTION
# --------------------------------------------------

def download_file(filename, output_dir, force=False):

    url = f"{BASE_URL}/{filename}?download=true"

    destination = output_dir / filename
    temp_file = output_dir / f"{filename}.part"

    if destination.exists() and not force:
        if destination.stat().st_size > 0:
            print(f"[SKIP] Already exists: {filename}")
            return destination

    for attempt in range(1, MAX_RETRIES + 1):

        try:

            print(f"\n[DOWNLOAD] {filename}")
            print(f"Attempt: {attempt}/{MAX_RETRIES}")

            request = Request(
                url,
                headers={
                    "User-Agent": "RMA-AMLDataPipeline/1.0"
                }
            )

            downloaded = 0

            with urlopen(request, timeout=60) as response:

                total_size = response.headers.get(
                    "Content-Length"
                )

                total_size = (
                    int(total_size)
                    if total_size else None
                )

                with open(temp_file, "wb") as file:

                    while True:

                        chunk = response.read(CHUNK_SIZE)

                        if not chunk:
                            break

                        file.write(chunk)

                        downloaded += len(chunk)

                        if total_size:
                            progress = (
                                downloaded / total_size
                            ) * 100

                            print(
                                f"\rProgress: {progress:.1f}%",
                                end=""
                            )

            if downloaded == 0:
                raise ValueError("Downloaded file is empty")

            temp_file.replace(destination)

            print(
                f"\n[SUCCESS] {filename} "
                f"({downloaded:,} bytes)"
            )

            return destination

        except (HTTPError, URLError, TimeoutError,
                OSError, ValueError) as error:

            print(f"\n[ERROR] {error}")

            if temp_file.exists():
                temp_file.unlink()

            if attempt < MAX_RETRIES:
                wait = attempt * 5

                print(f"Retrying in {wait} seconds...")
                time.sleep(wait)

    raise RuntimeError(
        f"Failed to download {filename} after {MAX_RETRIES} attempts"
    )


# --------------------------------------------------
# CSV VALIDATION
# --------------------------------------------------

def validate_csv(filepath):

    print(f"\n[VALIDATE] {filepath.name}")

    with open(
        filepath,
        "r",
        encoding="utf-8-sig",
        newline=""
    ) as file:

        reader = csv.reader(file)

        header = next(reader, None)

        if not header:
            raise ValueError(
                f"{filepath.name} has no CSV header"
            )

        row_count = sum(1 for _ in reader)

    print(f"Columns: {len(header)}")
    print(f"Records: {row_count:,}")
    print(f"Header: {header}")

    return row_count


# --------------------------------------------------
# MAIN
# --------------------------------------------------

def main():

    parser = argparse.ArgumentParser(
        description="Download IBM AMLSim sample dataset"
    )

    parser.add_argument(
        "--output-dir",
        type=Path,
        default=DEFAULT_OUTPUT_DIR
    )

    parser.add_argument(
        "--force",
        action="store_true",
        help="Download files again even if they exist"
    )

    args = parser.parse_args()

    output_dir = args.output_dir

    output_dir.mkdir(
        parents=True,
        exist_ok=True
    )

    print("=" * 60)
    print("IBM AMLSim DATASET DOWNLOAD")
    print("=" * 60)

    print(f"Dataset: {DATASET_NAME}")
    print(f"Destination: {output_dir}")

    try:

        downloaded_files = []

        for filename in FILES:

            filepath = download_file(
                filename,
                output_dir,
                args.force
            )

            downloaded_files.append(filepath)

        print("\n" + "=" * 60)
        print("DATASET VALIDATION")
        print("=" * 60)

        for filepath in downloaded_files:

            validate_csv(filepath)

        print("\n" + "=" * 60)
        print("DOWNLOAD COMPLETED SUCCESSFULLY")
        print("=" * 60)

        print(f"\nDataset location: {output_dir}")

    except Exception as error:

        print(f"\n[FATAL ERROR] {error}")

        sys.exit(1)


if __name__ == "__main__":
    main()
