import argparse
from datetime import date, timedelta
from commerce.ingestion import ingest_files
from commerce.storage import store


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--start", required=True)
    parser.add_argument("--end", required=True)
    args = parser.parse_args()
    day, end = date.fromisoformat(args.start), date.fromisoformat(args.end)
    landing = store("landing")
    while day <= end:
        for source in ("customers", "products", "fx", "items"):
            if any(k.endswith("/_SUCCESS") for k in landing.list(f"{source}/date={day}/")):
                ingest_files(str(day), source)
        day += timedelta(days=1)


if __name__ == "__main__":
    main()
