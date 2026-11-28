"""Enroll one isolated container profile without waiting for pending groups."""

from __future__ import annotations

import argparse

from common import TOKEN_VARIABLES, connect


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("role", choices=tuple(TOKEN_VARIABLES))
    args = parser.parse_args()
    session, label = connect(args.role)
    with session:
        print(f"[{label}] enrolled installation={session.installation_id}", flush=True)


if __name__ == "__main__":
    main()
