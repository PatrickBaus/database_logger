"""
Send a notification when a sensor changes.

A client, that shows or edits the sensors, can now follow the changes with `LISTEN sensors_changed` instead of querying
the table again and again. The payload is the uuid of the sensor. PostgreSQL sends it at the commit, and only once per
transaction, no matter how many rows of the sensor were changed. An update, that changes nothing, and sensors without a
uuid are not reported.
"""

# The names of the migrations start with a timestamp
# pylint: disable=invalid-name
import asyncpg

ENABLED = False


async def forward(connection: asyncpg.Connection) -> None:
    """Create the trigger, that sends the notifications."""
    await connection.execute("""
        CREATE FUNCTION notify_sensor_changed() RETURNS trigger
        LANGUAGE plpgsql AS $function$
        BEGIN
            IF TG_OP = 'UPDATE' AND OLD IS NOT DISTINCT FROM NEW THEN
                RETURN NULL;
            END IF;
            -- OLD is null for an insert, NEW for a delete. Both are reported, if the uuid was changed.
            PERFORM pg_notify('sensors_changed', changed.uuid::text)
            FROM (VALUES (OLD.uuid), (NEW.uuid)) AS changed(uuid)
            WHERE changed.uuid IS NOT NULL;
            RETURN NULL;
        END
        $function$
        """)
    await connection.execute("""
        CREATE TRIGGER notify_sensor_changed AFTER INSERT OR UPDATE OR DELETE ON sensors
        FOR EACH ROW EXECUTE FUNCTION notify_sensor_changed()
        """)


async def backward(connection: asyncpg.Connection) -> None:
    """Remove the trigger."""
    await connection.execute("DROP TRIGGER notify_sensor_changed ON sensors")
    await connection.execute("DROP FUNCTION notify_sensor_changed()")
