"""
Main entry point for the AI Inference Billing Data Warehouse pipeline.

Usage:
    python run_pipeline.py              # Full pipeline (generate data + all ETL layers)
    python run_pipeline.py --skip-gen   # Skip data generation, reuse existing CSVs
"""

import argparse
import sys
import os

sys.path.insert(0, os.path.dirname(__file__))

from src.orchestration.pipeline import PipelineOrchestrator


def main():
    parser = argparse.ArgumentParser(
        description="AI Inference Billing Data Warehouse Pipeline"
    )
    parser.add_argument(
        "--skip-gen",
        action="store_true",
        help="Skip synthetic data generation and use existing CSV files",
    )
    args = parser.parse_args()
    PipelineOrchestrator().run(skip_generation=args.skip_gen)


if __name__ == "__main__":
    main()
