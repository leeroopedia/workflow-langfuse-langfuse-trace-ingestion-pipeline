#!/usr/bin/env python3
"""
Validate Ingestion Events

Validates a batch of ingestion events against the Langfuse schemas
without processing them. Useful for debugging SDK event formatting.

Usage:
    python scripts/validate_events.py events.json
    python scripts/validate_events.py --help
"""

import argparse
import json
import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.validation.schemas import validate_event_batch

logger = logging.getLogger(__name__)


def main():
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "input",
        type=str,
        help="Path to a JSON file containing ingestion events",
    )
    parser.add_argument(
        "--verbose", "-v",
        action="store_true",
        help="Show details for valid events too",
    )
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
    )

    with open(args.input) as f:
        raw_events = json.load(f)

    if not isinstance(raw_events, list):
        raw_events = [raw_events]

    logger.info("Validating %d events from %s", len(raw_events), args.input)

    valid_events, errors = validate_event_batch(raw_events)

    print(f"\nResults: {len(valid_events)} valid, {len(errors)} errors\n")

    if errors:
        print("ERRORS:")
        for err in errors:
            print(f"  [{err.event_id}] {err.message}")
        print()

    if args.verbose and valid_events:
        print("VALID EVENTS:")
        for event in valid_events:
            print(f"  [{event.id}] type={event.type.value} ts={event.timestamp}")
        print()

    sys.exit(1 if errors else 0)


if __name__ == "__main__":
    main()
