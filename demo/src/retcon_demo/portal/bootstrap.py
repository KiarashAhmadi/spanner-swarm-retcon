"""Bootstrap CLI (``retcon-portal-bootstrap``) for the Cloud Support Portal database.

Creates a fresh Cloud Spanner database (failing closed if it already exists
unless ``--seed-only`` is supplied), applies the layered DDL files
(``0001_retcon_core.sql``, ``support_swarm.sql``, ``support_portal.sql``),
writes ownership metadata to ``portal.Meta``, optionally seeds idempotent base
fixtures (``--seed``), and flips ``portal.Meta.intake_enabled``
(``--enable-intake`` / ``--disable-intake``).
"""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path
from typing import Any

from google.api_core import exceptions as gcp_exceptions
from google.cloud import spanner

OWNER_VALUE = "support-portal"
SCHEMA_VERSION = "1"
DDL_TIMEOUT_SECONDS = 300


def split_ddl_statements(sql_text: str, database_id: str) -> list[str]:
    """Strip ``--`` line comments outside quotes, substitute ``${DATABASE}``, split on ``;``."""
    stmts: list[str] = []
    cur: list[str] = []
    in_single = False
    in_double = False
    in_backtick = False
    in_line_comment = False

    n = len(sql_text)
    i = 0
    while i < n:
        ch = sql_text[i]
        if in_line_comment:
            if ch == "\n":
                in_line_comment = False
                cur.append("\n")
            i += 1
            continue
        if in_single:
            cur.append(ch)
            if ch == "\\" and i + 1 < n:
                i += 1
                cur.append(sql_text[i])
            elif ch == "'":
                if i + 1 < n and sql_text[i + 1] == "'":
                    i += 1
                    cur.append(sql_text[i])
                else:
                    in_single = False
            i += 1
            continue
        if in_double:
            cur.append(ch)
            if ch == "\\" and i + 1 < n:
                i += 1
                cur.append(sql_text[i])
            elif ch == '"':
                in_double = False
            i += 1
            continue
        if in_backtick:
            cur.append(ch)
            if ch == "`":
                in_backtick = False
            i += 1
            continue

        if ch == "-" and i + 1 < n and sql_text[i + 1] == "-":
            in_line_comment = True
            i += 2
            continue
        if ch == "'":
            in_single = True
            cur.append(ch)
        elif ch == '"':
            in_double = True
            cur.append(ch)
        elif ch == "`":
            in_backtick = True
            cur.append(ch)
        elif ch == ";":
            stmt = "".join(cur).strip()
            if stmt:
                stmts.append(stmt.replace("${DATABASE}", database_id))
            cur.clear()
        else:
            cur.append(ch)
        i += 1

    tail = "".join(cur).strip()
    if tail:
        stmts.append(tail.replace("${DATABASE}", database_id))
    return stmts


def resolve_ddl_paths(repo_root: Path | None = None) -> tuple[Path, Path, Path]:
    """Locate core, support_swarm, and support_portal DDL files in repo or container layout."""
    candidates: list[Path] = []
    if repo_root is not None:
        candidates.append(repo_root)
    here = Path(__file__).resolve()
    # Repo layout: <root>/demo/src/retcon_demo/portal/bootstrap.py -> parents[4]
    if len(here.parents) >= 5:
        candidates.append(here.parents[4])
    candidates.append(Path("/app"))
    candidates.append(Path.cwd())

    for root in candidates:
        core = root / "schema" / "migrations" / "0001_retcon_core.sql"
        swarm = root / "demo" / "schema" / "support_swarm.sql"
        portal = root / "demo" / "schema" / "support_portal.sql"
        if core.is_file() and swarm.is_file() and portal.is_file():
            return core, swarm, portal

    searched = ", ".join(str(c) for c in candidates)
    raise FileNotFoundError(
        "Could not locate 0001_retcon_core.sql, support_swarm.sql, and support_portal.sql "
        f"(searched: {searched})"
    )


def _set_meta(database: Any, entries: dict[str, str]) -> None:
    def _txn(txn: Any) -> None:
        txn.insert_or_update(
            "portal.Meta",
            columns=["Key", "Value", "UpdatedAt"],
            values=[[k, v, spanner.COMMIT_TIMESTAMP] for k, v in entries.items()],
        )

    database.run_in_transaction(_txn)


def _verify_owner(database: Any) -> None:
    with database.snapshot() as snap:
        try:
            rows = list(
                snap.execute_sql(
                    "SELECT Value FROM portal.Meta WHERE Key = 'owner'",
                )
            )
        except Exception as exc:
            raise RuntimeError(
                "Existing database does not appear to be owned by support-portal "
                f"(failed reading portal.Meta): {exc}"
            ) from exc
    if not rows or str(rows[0][0]) != OWNER_VALUE:
        found = rows[0][0] if rows else "<missing>"
        raise RuntimeError(
            f"Refusing to operate on database: portal.Meta.owner is {found!r}, "
            f"expected {OWNER_VALUE!r}"
        )


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="retcon-portal-bootstrap",
        description="Create and/or seed the isolated Cloud Support Portal Spanner database.",
    )
    parser.add_argument(
        "--project",
        default=os.environ.get("RETCON_SPANNER_PROJECT", "").strip(),
        help="GCP project ID (default: $RETCON_SPANNER_PROJECT).",
    )
    parser.add_argument(
        "--instance",
        default=os.environ.get("RETCON_SPANNER_INSTANCE", "").strip(),
        help="Cloud Spanner instance ID (default: $RETCON_SPANNER_INSTANCE).",
    )
    parser.add_argument(
        "--database",
        default=os.environ.get("RETCON_DATABASE", "").strip(),
        help="Cloud Spanner database ID (default: $RETCON_DATABASE).",
    )
    parser.add_argument(
        "--max-slots",
        type=int,
        default=int(os.environ.get("PORTAL_MAX_SLOTS", "20")),
        help="Number of worker slots to initialize during --seed (default: 20).",
    )
    parser.add_argument(
        "--repo-root",
        type=Path,
        default=None,
        help="Optional root directory containing schema/ and demo/schema/.",
    )
    parser.add_argument(
        "--seed-only",
        action="store_true",
        help="Skip database creation/DDL and operate on an existing portal-owned database.",
    )
    parser.add_argument(
        "--seed",
        action="store_true",
        help="Run idempotent seed_base_store() to populate worker slots and sample catalog rows.",
    )
    intake_group = parser.add_mutually_exclusive_group()
    intake_group.add_argument(
        "--enable-intake",
        action="store_true",
        help="Set portal.Meta.intake_enabled = 'true'.",
    )
    intake_group.add_argument(
        "--disable-intake",
        action="store_true",
        help="Set portal.Meta.intake_enabled = 'false'.",
    )
    return parser


def run_bootstrap(args: argparse.Namespace) -> int:
    if not args.project or not args.instance or not args.database:
        print(
            "Error: --project, --instance, and --database (or RETCON_SPANNER_PROJECT, "
            "RETCON_SPANNER_INSTANCE, RETCON_DATABASE) are required.",
            file=sys.stderr,
        )
        return 2

    client = spanner.Client(project=args.project)
    try:
        instance = client.instance(args.instance)
        database = instance.database(args.database)

        if not args.seed_only:
            if database.exists():
                print(
                    f"Error: database {args.database!r} already exists. "
                    "Pass --seed-only to seed an existing portal-owned database.",
                    file=sys.stderr,
                )
                return 1

            core_path, swarm_path, portal_path = resolve_ddl_paths(args.repo_root)
            core_stmts = split_ddl_statements(core_path.read_text(encoding="utf-8"), args.database)
            swarm_stmts = split_ddl_statements(
                swarm_path.read_text(encoding="utf-8"), args.database
            )
            portal_stmts = split_ddl_statements(
                portal_path.read_text(encoding="utf-8"), args.database
            )
            # Apply core + swarm + portal DDL together in one CreateDatabase call; fall back
            # to create(core + swarm) + update_ddl(portal) if Spanner rejects chained DDL.
            all_stmts = [*core_stmts, *swarm_stmts, *portal_stmts]
            create_db = instance.database(args.database, ddl_statements=all_stmts)
            try:
                op = create_db.create()
                op.result(timeout=DDL_TIMEOUT_SECONDS)
            except gcp_exceptions.AlreadyExists:
                print(
                    f"Error: database {args.database!r} already exists. "
                    "Pass --seed-only to seed an existing portal-owned database.",
                    file=sys.stderr,
                )
                return 1
            except gcp_exceptions.InvalidArgument as exc:
                # Fallback if Spanner rejects chained ALTER CHANGE STREAM in one CreateDatabase.
                msg_lower = str(exc).lower()
                if "retconchanges" not in msg_lower and "change stream" not in msg_lower:
                    raise
                base_db = instance.database(
                    args.database, ddl_statements=[*core_stmts, *swarm_stmts]
                )
                base_db.create().result(timeout=DDL_TIMEOUT_SECONDS)
                database = instance.database(args.database)
                database.update_ddl(portal_stmts).result(timeout=DDL_TIMEOUT_SECONDS)
            else:
                database = instance.database(args.database)

            _set_meta(
                database,
                {
                    "owner": OWNER_VALUE,
                    "schema_version": SCHEMA_VERSION,
                    "intake_enabled": "false",
                },
            )
            print(f"Created database {args.database!r} with core + swarm + portal schema.")
        else:
            if not database.exists():
                print(f"Error: database {args.database!r} does not exist.", file=sys.stderr)
                return 1
            _verify_owner(database)

        if args.seed:
            import retcon

            from retcon_demo.portal.config import ControllerConfig
            from retcon_demo.portal.store import PortalStore

            cfg = ControllerConfig(
                project=args.project,
                instance=args.instance,
                database=args.database,
                auth_mode="none",
                max_slots=max(1, int(args.max_slots)),
            )
            retcon_client = retcon.Client(
                args.project, args.instance, args.database, spanner_database=database
            )
            store = PortalStore(cfg, retcon_client=retcon_client, database=database)
            result = store.seed_base_store()
            print(f"Seeded base store: {result}")

        if args.enable_intake:
            _set_meta(database, {"intake_enabled": "true"})
            print("Set portal.Meta.intake_enabled = 'true'.")
        elif args.disable_intake:
            _set_meta(database, {"intake_enabled": "false"})
            print("Set portal.Meta.intake_enabled = 'false'.")

        return 0
    finally:
        client.close()


def main(argv: list[str] | None = None) -> None:
    parser = _build_parser()
    args = parser.parse_args(argv)
    try:
        code = run_bootstrap(args)
    except Exception as exc:  # noqa: BLE001
        print(f"Error: {exc}", file=sys.stderr)
        sys.exit(1)
    sys.exit(code)


if __name__ == "__main__":
    main()
