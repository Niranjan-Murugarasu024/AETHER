from pathlib import Path
import os
import sys

import psycopg
from dotenv import load_dotenv


ROOT = Path(__file__).resolve().parents[2]
ENV_FILE = ROOT / ".env"


def main() -> int:
    if not ENV_FILE.exists():
        print(f"FAIL: Environment file not found: {ENV_FILE}")
        return 1

    load_dotenv(ENV_FILE)

    required = [
        "POSTGRES_USER",
        "POSTGRES_PASSWORD",
        "POSTGRES_HOST_PORT",
        "POSTGRES_APP_DB",
    ]

    missing = [name for name in required if not os.getenv(name)]

    if missing:
        print(f"FAIL: Missing environment variables: {', '.join(missing)}")
        return 1

    connection_config = {
        "host": "localhost",
        "port": int(os.environ["POSTGRES_HOST_PORT"]),
        "dbname": os.environ["POSTGRES_APP_DB"],
        "user": os.environ["POSTGRES_USER"],
        "password": os.environ["POSTGRES_PASSWORD"],
        "connect_timeout": 5,
        "application_name": "aether_day4_connection_check",
    }

    print("\n========== AETHER DAY 4 POSTGRESQL CHECK ==========")
    print(f"Host: localhost")
    print(f"Port: {connection_config['port']}")
    print(f"Database: {connection_config['dbname']}")
    print("Credentials: loaded from .env (values hidden)")

    try:
        with psycopg.connect(**connection_config) as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    SELECT
                        current_database(),
                        current_user,
                        inet_server_addr()::text,
                        inet_server_port(),
                        version()
                    """
                )

                database, user, server_address, server_port, version = (
                    cursor.fetchone()
                )

                print("\n========== SERVER IDENTITY ==========")
                print(f"Database: {database}")
                print(f"User: {user}")
                print(f"Server address: {server_address}")
                print(f"Server port: {server_port}")
                print(f"Version: {version}")

                cursor.execute(
                    """
                    SELECT
                        has_database_privilege(
                            current_user,
                            current_database(),
                            'CREATE'
                        ),
                        has_schema_privilege(
                            current_user,
                            'public',
                            'CREATE'
                        )
                    """
                )

                database_create, public_create = cursor.fetchone()

                print("\n========== PRIVILEGE CHECK ==========")
                print(f"Database CREATE privilege: {database_create}")
                print(f"Public schema CREATE privilege: {public_create}")

                cursor.execute(
                    """
                    SELECT schema_name
                    FROM information_schema.schemata
                    WHERE schema_name NOT IN (
                        'pg_catalog',
                        'information_schema'
                    )
                    ORDER BY schema_name
                    """
                )

                schemas = [row[0] for row in cursor.fetchall()]

                cursor.execute(
                    """
                    SELECT
                        table_schema,
                        table_name,
                        table_type
                    FROM information_schema.tables
                    WHERE table_schema NOT IN (
                        'pg_catalog',
                        'information_schema'
                    )
                    ORDER BY table_schema, table_name
                    """
                )

                tables = cursor.fetchall()

                print("\n========== APPLICATION SCHEMAS ==========")
                for schema in schemas:
                    print(f"- {schema}")

                print("\n========== APPLICATION TABLES ==========")
                if tables:
                    for schema, table, table_type in tables:
                        print(f"- {schema}.{table} ({table_type})")
                else:
                    print("No application tables found.")

                print("\n========== RESULT ==========")

                if database != "aether":
                    print("FAIL: Connected to an unexpected database.")
                    return 1

                if not database_create or not public_create:
                    print(
                        "WARNING: The connection works, but one or more "
                        "CREATE privileges are unavailable."
                    )
                else:
                    print("PASS: PostgreSQL connection and privileges verified.")

                print("No database objects were created or modified.")
                return 0

    except (psycopg.Error, ValueError) as exc:
        print(f"\nFAIL: PostgreSQL diagnostic failed: {type(exc).__name__}: {exc}")
        return 1


if __name__ == "__main__":
    sys.exit(main())
