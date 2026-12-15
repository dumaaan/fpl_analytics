import sys
from pathlib import Path


def run_pipeline() -> None:
    """Entry point for `poetry run fpl-pipeline`."""
    import argparse

    from fpl_analytics.logs import setup_logging
    from fpl_analytics.pipeline import PipelineBusy, run

    setup_logging()

    parser = argparse.ArgumentParser(description="Fetch FPL data into the raw store and build the database.")
    parser.add_argument("--from-raw", metavar="RUN",
                        help='Build from a saved raw run, with no API calls: "latest", a date (YYYY-MM-DD) '
                             "or a run stamp (YYYYMMDDTHHMMSSZ).")
    parser.add_argument("--output", type=Path, help="Write the database here instead of data/fpl.duckdb.")
    args = parser.parse_args()
    try:
        run(from_raw=args.from_raw, output=args.output)
    except PipelineBusy as exc:
        print(exc)
        sys.exit(1)


def run_dashboard() -> None:
    """Entry point for `poetry run fpl-dashboard`. Launches Streamlit."""
    from streamlit.web import cli as st_cli

    app_path = Path(__file__).resolve().parent.parent / "dashboard" / "app.py"
    sys.argv = ["streamlit", "run", str(app_path)]
    sys.exit(st_cli.main())
