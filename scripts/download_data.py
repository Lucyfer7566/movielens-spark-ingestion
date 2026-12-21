"""CLI compatibility wrapper for the installed package command."""
from movielens_ingest.download_data import main

if __name__ == "__main__":
    raise SystemExit(main())
