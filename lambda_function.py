"""SQS consumer for capsule.sealed events. No AWS API calls from the VPC."""

import json
import logging
import math
import os
import time
from contextlib import suppress
from datetime import datetime, timezone

import pg8000.dbapi


logger = logging.getLogger()
logger.setLevel(logging.INFO)


def parse_event(body):
    event = json.loads(body)
    if not isinstance(event, dict):
        raise ValueError("Event body must be a JSON object")
    if type(event.get("schema_version")) is not int or event["schema_version"] != 1:
        raise ValueError("Unsupported schema_version")
    if event.get("event_type") != "capsule.sealed":
        raise ValueError("Unsupported event_type")
    capsule_id = event.get("capsule_id")
    if type(capsule_id) is not int or capsule_id <= 0:
        raise ValueError("capsule_id must be a positive integer")
    if event.get("event_id") != f"capsule.sealed:{capsule_id}":
        raise ValueError("event_id does not match capsule_id")
    occurred_at = event.get("occurred_at")
    if not isinstance(occurred_at, str) or not occurred_at.endswith("Z"):
        raise ValueError("occurred_at must be an RFC3339 UTC timestamp")
    datetime.fromisoformat(occurred_at[:-1] + "+00:00")
    return event


def connect_db():
    return pg8000.dbapi.connect(
        host=os.environ["DB_HOST"],
        port=int(os.environ.get("DB_PORT", "5432")),
        database=os.environ["DB_NAME"],
        user=os.environ["DB_USER"],
        password=os.environ["DB_PASSWORD"],
        ssl_context=True,  # Require TLS; no plaintext fallback.
        timeout=5,
        application_name="timecapsule-dev-mailer",
    )


def sealed_message(title, open_at):
    # RDS stores this TIMESTAMP without time zone in UTC, as does the PHP app.
    if open_at.tzinfo is not None:
        open_at = open_at.astimezone(timezone.utc)
    months = ("Jan", "Feb", "Mar", "Apr", "May", "Jun",
              "Jul", "Aug", "Sep", "Oct", "Nov", "Dec")
    formatted = (f"{open_at.day} {months[open_at.month - 1]} "
                 f"{open_at.year}, {open_at:%H:%M} UTC")
    return f'Capsule "{title}" was sealed for you until {formatted}.'


def process_event(event):
    delay = float(os.environ.get("MAIL_DELAY_SECONDS", "3"))
    if not math.isfinite(delay) or delay < 0:
        raise ValueError("MAIL_DELAY_SECONDS must be finite and non-negative")
    time.sleep(delay)

    connection = connect_db()
    cursor = None
    try:
        cursor = connection.cursor()
        cursor.execute("SET LOCAL TIME ZONE 'UTC'")
        cursor.execute("SET LOCAL statement_timeout = '5s'")
        cursor.execute(
            """SELECT c.id, c.user_id,
                      COALESCE(c.recipient_email, u.email), c.title, c.open_at
                 FROM capsules AS c
                 JOIN users AS u ON u.id = c.user_id
                WHERE c.id = %s""",
            (event["capsule_id"],),
        )
        capsule = cursor.fetchone()
        if capsule is None:
            # Deleting a capsule also deletes its notifications in the PHP app.
            connection.commit()
            return "skipped_deleted"

        capsule_id, user_id, recipient, title, open_at = capsule
        cursor.execute(
            """INSERT INTO notifications
                   (capsule_id, user_id, recipient, message, event_id)
                 VALUES (%s, %s, %s, %s, %s)
                 ON CONFLICT (event_id) DO NOTHING
                 RETURNING id""",
            (capsule_id, user_id, recipient,
             sealed_message(title, open_at), event["event_id"]),
        )
        inserted = cursor.fetchone()
        connection.commit()
        return "created" if inserted is not None else "duplicate"
    except Exception:
        with suppress(Exception):
            connection.rollback()
        raise  # SQS must retry database failures, rather than acknowledge them.
    finally:
        if cursor is not None:
            with suppress(Exception):
                cursor.close()
        with suppress(Exception):
            connection.close()


def lambda_handler(event, context):
    processed = 0
    for record in event["Records"]:
        payload = parse_event(record["body"])
        outcome = process_event(payload)
        logger.info("notification_%s event_id=%s capsule_id=%s",
                    outcome, payload["event_id"], payload["capsule_id"])
        processed += 1
    return {"processed": processed}
