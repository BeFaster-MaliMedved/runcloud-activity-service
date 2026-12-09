"""Operational commands (run inside the service container):

    python -m app.cli trigger-scheduled-sync

`trigger-scheduled-sync` queues incremental syncs for all healthy connections, exactly like
POST /internal/v1/sync/scheduled. Locally it stands in for the future Azure Function timer.
"""

from __future__ import annotations

import argparse
import json
import uuid

from app.core.config import get_settings
from app.core.logging import configure_logging
from app.db.session import create_db_engine, create_session_factory
from app.services import sync


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m app.cli")
    parser.add_argument("command", choices=["trigger-scheduled-sync"])
    args = parser.parse_args(argv)

    settings = get_settings()
    configure_logging(settings.log_level)
    engine = create_db_engine(settings)
    try:
        with create_session_factory(engine)() as session:
            if args.command == "trigger-scheduled-sync":
                result = sync.queue_scheduled(session, settings, f"scheduled-{uuid.uuid4().hex}")
                print(json.dumps(result))
    finally:
        engine.dispose()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
