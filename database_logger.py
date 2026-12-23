#!/usr/bin/env python
# ##### BEGIN GPL LICENSE BLOCK #####
#
# Copyright (C) 2021  Patrick Baus
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU General Public License for more details.

# You should have received a copy of the GNU General Public License
# along with this program.  If not, see <http://www.gnu.org/licenses/>.
#
# ##### END GPL LICENSE BLOCK #####
"""
This is a demo logger for the Kraken sensor system. It connects to the MQTT broker and pushes all data from data
sources, that are configured, into a database.
"""

from __future__ import annotations

import asyncio
import itertools
import json
import logging
import signal
import sys
import warnings
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager, contextmanager, suppress
from datetime import datetime, timezone
from decimal import Decimal
from typing import TypedDict, cast
from uuid import UUID

import aiomqtt
import asyncpg
from paho.mqtt.client import (
    convert_connack_rc_to_reason_code,
    convert_disconnect_error_code_to_reason_code,
    error_string,
)
from paho.mqtt.enums import ConnackCode, MQTTErrorCode
from paho.mqtt.reasoncodes import ReasonCode

from _version import __version__
from event_store import Backlog
from logger_settings import DatabaseSettings, LogSettings, MqttSettings, QueueSettings, StartupMigrationLoginSettings
from mqtt_client import MqttClient
from rollups import backfill
from schema_migrations import (
    MigrationError,
    SchemaVersionError,
    check_schema,
    describe_database_error,
    load_migrations,
    migrate,
)
from settings_sources import SettingsError, load_settings
from typedefs import DatabaseParams, MQTTParams

POSTGRES_STMS = {
    # Inserts a batch of events in a single round trip and returns the (1-based) position of every event, that was not
    # inserted, because its sensor is unknown or disabled, or because it is already in the database. The events are
    # passed as one array per column.
    # The database rejects rows without a sensor id (sensor_data.sensor_id is NOT NULL) and duplicates. A batch is a
    # single transaction, so one rejected row would abort all of it. Therefore, the statement skips and reports these
    # events instead.
    "insert_data": """
        WITH events AS (
            SELECT data.idx, data.time, sensors.id AS sensor_id, data.value
            FROM unnest($1::timestamptz[], $2::uuid[], $3::integer[], $4::numeric[])
                WITH ORDINALITY AS data(time, uuid, sid, value, idx)
            LEFT JOIN sensors ON sensors.uuid = data.uuid AND sensors.sensor_sid = data.sid AND sensors.enabled
        ), inserted AS (
            INSERT INTO sensor_data (time, sensor_id, value)
            -- Only the first event of a sensor and time in the batch, which the query below reports as stored
            SELECT DISTINCT ON (sensor_id, time) time, sensor_id, value FROM events WHERE sensor_id IS NOT NULL
            ORDER BY sensor_id, time, idx
            ON CONFLICT DO NOTHING
            RETURNING time, sensor_id
        )
        SELECT idx, sensor_id IS NULL AS is_unknown FROM (
            SELECT
                events.idx,
                events.sensor_id,
                inserted.sensor_id IS NOT NULL AS is_inserted,
                row_number() OVER (PARTITION BY events.sensor_id, events.time ORDER BY events.idx) AS occurrence
            FROM events
            LEFT JOIN inserted ON inserted.sensor_id = events.sensor_id AND inserted.time = events.time
        ) AS result
        WHERE sensor_id IS NULL OR NOT is_inserted OR occurrence > 1
        ORDER BY idx
    """,
}

# The maximum number of events written to the database in a single round trip. The batches only fill up when there is a
# backlog, e.g. when catching up after a reconnect. Otherwise, events are written as soon as they arrive.
MAX_BATCH_SIZE = 1000

# A connection can break without the database host closing or resetting it, e.g. if a cable is pulled, the host is
# powered off or a firewall forgets the connection. Neither asyncpg nor (by default) the operating system notice this.
# A query then waits for its answer until the operating system gives up sending it, which takes about 15 minutes on
# Linux, or forever, if nothing was sent, or if there is still something acknowledging the data. The same is true for
# closing the connection.

# The time the database has to answer a query is a setting (DATABASE_COMMAND_TIMEOUT), see DatabaseParams.
# The time in seconds the database has to close the connection, before it is dropped
DATABASE_CLOSE_TIMEOUT = 5
# A consumer, that did not get an event for this time in seconds, checks its connection using a trivial query. This is
# one query per consumer and interval, and only while there is nothing else to do.
IDLE_CHECK_INTERVAL = 30
# The time in seconds the database has to answer the check
IDLE_CHECK_TIMEOUT = 10
# The time in seconds between the attempts to migrate with a login, that the database rejected, like Kraken does. The
# login only works after a change of the database or of the settings, so there is no need to try it more often.
LOGIN_RETRY_INTERVAL = 5

# Docker kills a container 10 seconds after telling it to stop. The queued events have to be saved by then.

# The time in seconds the queued events have to be written to the database, when the logger is stopped
SHUTDOWN_WRITE_TIMEOUT = 5
# The time in seconds the MQTT broker has to close the connection, when the logger is stopped
SHUTDOWN_DISCONNECT_TIMEOUT = 2

# The errors of the migrations at startup, that may go away, if the logger tries again: the database cannot be reached,
# is starting or shutting down, or the connection was lost. The runner raises a lost connection as the error of asyncpg,
# the migration, that was running, was rolled back. Other errors of the database, e.g. a login, that was refused, or a
# missing privilege, need a change of the settings or of the database, so the logger stops.
MIGRATION_RETRY_ERRORS = (
    OSError,  # Includes TimeoutError and ConnectionRefusedError
    asyncpg.exceptions.PostgresConnectionError,  # Includes ConnectionDoesNotExistError
    asyncpg.exceptions.OperatorInterventionError,  # Includes CannotConnectNowError and AdminShutdownError
    asyncpg.exceptions.TooManyConnectionsError,
    asyncpg.exceptions.InterfaceError,  # A query on a closed connection, e.g. to release the lock
)

# A row of the insert_data statement: (time, uuid, sid, value)
DatabaseRow = tuple[datetime, UUID, int, "int | Decimal"]


@contextmanager
def closed_connection_as_lost() -> Iterator[None]:
    """
    Raise the error of asyncpg for a query on a connection, that the database has just closed, as a lost connection.

    asyncpg raises an `InternalClientError`, if the database closes an idle connection, e.g. because it is terminated by
    an administrator, and the query is started before the socket is closed. The database sends an error first, which
    asyncpg does not expect without a query. It drops the error, waits for the database to recover from it (state 2),
    rejects the query, because it cannot switch to the state of the query, and closes the connection. asyncpg does not
    use an exception of its own, so it can only be told apart by its message, which does not help the user. Should
    asyncpg ever change it, the error is raised as is.

    Raises
    ------
    asyncpg.exceptions.ConnectionDoesNotExistError
        If the connection was closed by the database right before the query.
    """
    try:
        yield
    except asyncpg.exceptions.InternalClientError as exc:
        if str(exc).endswith("; another operation (2) is in progress"):
            raise asyncpg.exceptions.ConnectionDoesNotExistError(
                "connection was closed by the database before the query was sent"
            ) from exc
        raise


class DataEventDict(TypedDict):
    """The kraken data package"""

    timestamp: Decimal
    sid: int
    unit: str
    uuid: str
    value: int | Decimal


class DatabaseLogger:
    """
    The database logger connects to the MQTT broker and pushes all data to the database.
    """

    def __init__(self):
        """
        Creates a sensorDaemon object.
        """
        self.__logger = logging.getLogger(__name__)
        self.__backlog: Backlog[DataEventDict] = Backlog()
        self.__producer: asyncio.Task[None] | None = None
        self.__is_stopping = False

    @asynccontextmanager
    # pylint: disable=too-many-arguments,too-many-positional-arguments
    async def database_connector(
        self, hostname: str, port: int, username: str, password: str, database: str, **kwargs
    ) -> asyncpg.Connection:
        """
        A wrapper around asyncpg.connect() to create a context manager.

        Parameters
        ----------
        hostname: str
            The database hostname
        port: int
            The database port
        username: str
            The database username
        password: str
            The database password
        database: str
            The database name
        **kwargs: dict, optional
            These parameters will be passed to asyncpg.connect() as well

        Yields
        -------
        asyncpg.Connection
            An asyncpg PostgreSQL connection

        """
        conn = await asyncpg.connect(
            user=username, password=password, database=database, host=hostname, port=port, **kwargs
        )
        try:
            yield conn
        finally:
            try:
                # This also cancels a query, that timed out, so the database does not keep working on it
                await conn.close(timeout=DATABASE_CLOSE_TIMEOUT)
            except TimeoutError:
                # The host does not answer, because the connection is broken. asyncpg has dropped the connection, so
                # there is nothing left to do. This must not replace the error or the cancellation, that got us here.
                pass

    async def _queue_message(self, message: aiomqtt.Message, output_queue: asyncio.Queue[DataEventDict]) -> None:
        """Decode a message of the MQTT broker and put the event into the queue. Invalid messages are logged."""
        self.__logger.debug("MQTT message received: (%s).", message.payload)
        try:
            # aiomqtt allows any type of payload, those, that cannot be decoded, raise a TypeError
            event = json.loads(cast(bytes, message.payload), parse_float=Decimal)
            # TODO: validate event
            await output_queue.put(event)
        except (json.decoder.JSONDecodeError, TypeError):
            self.__logger.warning("Received invalid message '%s' on channel '%s'.", message.payload, message.topic)

    @asynccontextmanager
    async def mqtt_connector(self, output_queue: asyncio.Queue[DataEventDict], **kwargs) -> AsyncIterator[MqttClient]:
        """
        Connect to the MQTT broker. The messages, that were received, but not read, when the connection is closed, are
        put into the queue, because the broker does not send them again.

        Parameters
        ----------
        output_queue: Queue of DataEventDict
            The queue of the producer
        **kwargs: dict
            The parameters of the client

        Yields
        ------
        MqttClient
            The connected client
        """
        client = MqttClient(**kwargs)
        try:
            async with client:
                yield client
        finally:
            for message in client.take_messages():
                await self._queue_message(message, output_queue)

    @staticmethod
    def _calculate_timeout(last_reconnect_attempt: float, reconnect_interval: float) -> float:
        return max(0.0, reconnect_interval - (asyncio.get_running_loop().time() - last_reconnect_attempt))

    # pylint: disable=too-many-arguments,too-many-positional-arguments,too-many-locals,too-many-branches
    # pylint: disable=too-many-statements
    async def mqtt_producer(
        self,
        mqtt_config: MQTTParams,
        output_queue: asyncio.Queue[DataEventDict],
        reconnect_interval: float = 3,
    ) -> None:
        """
        The producer connects to the MQTT broker and streams Kraken data to be sent to the database.

        Parameters
        ----------
        mqtt_config: MQTTParams
            The client id/identifier used by the data logger to enable MQTT persistence when subscribing to topics.
            Setting this to None will use a random client id and disables persistent messages.
            The username/password is used for authentication with the MQTT server. Set to None if no username is
            required.
        output_queue: Queue of DataEventDict
            The data read from the MQTT stream
        reconnect_interval: float, default=3
            Time in seconds between connection attempts.
        """
        previous_reconnect_attempt = asyncio.get_running_loop().time() - reconnect_interval
        # Iterate over the list of hostnames until the end of time. The list is never empty, so the loop does not end
        # and there is no branch to the end of the function, that could be covered.
        for broker in itertools.cycle(mqtt_config.hosts):  # pragma: no branch
            # Wait for at least reconnect_interval before connecting again
            timeout = self._calculate_timeout(previous_reconnect_attempt, reconnect_interval)
            if round(timeout) > 0:  # Do not print '0 s' as this is confusing, Waiting for less than a second is OK.
                self.__logger.info("Delaying reconnect by %.0f s.", timeout)
            await asyncio.sleep(timeout)
            previous_reconnect_attempt = asyncio.get_running_loop().time()

            try:
                # Connect to the MQTT broker
                self.__logger.info("Connecting producer to MQTT broker at '%s'.", broker)
                async with self.mqtt_connector(
                    output_queue,
                    hostname=broker.hostname,
                    port=broker.port,
                    tls_context=broker.tls_context(mqtt_config.tls_insecure),
                    **mqtt_config.model_dump(exclude={"hosts", "tls_insecure"}),
                    clean_session=not bool(mqtt_config.identifier),
                ) as client:
                    self.__logger.info("Successfully connected producer to MQTT broker at '%s'.", broker)
                    # aiomqtt does not raise, if the broker rejects the subscription. It returns the reason codes of the
                    # SUBACK packet, one per topic. With the callback API of paho-mqtt used by aiomqtt, these are
                    # ReasonCode objects for all versions of the MQTT protocol.
                    reasons = cast("list[ReasonCode]", await client.subscribe("sensors/#", qos=2))
                    if not reasons or reasons[0].is_failure:
                        if reasons:
                            # MQTT 3.1.1 only knows a single failure (128, "Unspecified error"). RabbitMQ sends it, if
                            # the user must not read the topic.
                            is_permission_error = reasons[0].getName() in ("Unspecified error", "Not authorized")
                            self.__logger.error(
                                "MQTT server (%s) rejected the subscription to 'sensors/#': %s (code %i).%s"
                                " Retrying.",
                                broker,
                                reasons[0].getName(),
                                reasons[0].value,
                                " Check the permissions of the MQTT user." if is_permission_error else "",
                            )
                        else:
                            # A SUBACK packet without a reason code violates the protocol. There is no telling, whether
                            # the broker has accepted the subscription, so do not rely on it.
                            self.__logger.error(
                                "MQTT server (%s) did not tell, whether it accepted the subscription to"
                                " 'sensors/#'. Retrying.",
                                broker,
                            )
                        # Do not stay connected to a broker, that does not send any messages. Leave the connection and
                        # try again later. RabbitMQ closes the connection itself after rejecting the subscription. Give
                        # it the time to do so, instead of closing the connection from both sides at the same time.
                        with suppress(aiomqtt.MqttError, TimeoutError):
                            await asyncio.wait_for(anext(client.messages), timeout=min(1.0, reconnect_interval))
                        continue
                    # The broker may grant a lower QoS than requested. RabbitMQ always grants QoS 1 instead of QoS 2.
                    self.__logger.debug("Subscribed to 'sensors/#': %s.", reasons[0].getName())
                    async for message in client.messages:
                        # if message.topic.matches("sensors/+/+/+"):
                        await self._queue_message(message, output_queue)
            except aiomqtt.exceptions.MqttConnectError as exc:
                # The broker answered, but rejected the connection. paho-mqtt reports the reason as a ReasonCode for all
                # versions of the MQTT protocol, aiomqtt accepts the return code of an MQTT 3.1.1 CONNACK (int) as well.
                reason = (
                    exc.rc
                    if isinstance(exc.rc, ReasonCode)
                    else convert_connack_rc_to_reason_code(cast(ConnackCode, exc.rc))  # Any unknown int is accepted
                )
                # This is most likely an error of the configuration, so tell the user where to look. Do not log the
                # credentials.
                is_login_error = reason.getName() in ("Bad user name or password", "Not authorized")
                self.__logger.error(
                    "MQTT server (%s) rejected the connection: %s (code %i).%s Retrying.",
                    broker,
                    reason.getName(),
                    exc.rc.value if isinstance(exc.rc, ReasonCode) else exc.rc,
                    " Check MQTT_CLIENT_USER and MQTT_CLIENT_PASSWORD." if is_login_error else "",
                )
            except aiomqtt.MqttCodeError as exc:
                # A call of the client failed, which is client.subscribe() here: a lost connection is raised as an
                # MqttError (see below) and a subscription rejected by the broker is not raised at all. paho-mqtt
                # reports an MQTTErrorCode (int), e.g. 4 (MQTT_ERR_NO_CONN), if the connection is gone when subscribing.
                # aiomqtt accepts a ReasonCode or None as well.
                code = exc.rc
                if isinstance(code, ReasonCode):
                    error = f"{code.getName()} (code {code.value})"
                elif code is None:
                    error = "Unknown error"
                else:
                    error = f"{error_string(code).rstrip('.')} (code {int(code)})"
                self.__logger.error("MQTT server (%s) error: %s. Reconnecting.", broker, error)
            except aiomqtt.MqttError as exc:
                # aiomqtt converts the OSError raised when opening the socket to an MqttError (raise ... from None),
                # which only has the message of the OSError. The OSError itself is still available as its context.
                if isinstance(exc.__cause__, aiomqtt.MqttCodeError):
                    # The connection was lost while waiting for messages. aiomqtt raises an MqttError from the
                    # MqttCodeError, that has the reason of the disconnect. As above, paho-mqtt reports it as a
                    # ReasonCode, aiomqtt accepts the error code of paho-mqtt (int) as well.
                    code = exc.__cause__.rc
                    reason = (
                        code
                        if isinstance(code, ReasonCode)
                        else convert_disconnect_error_code_to_reason_code(cast(MQTTErrorCode, code))
                    )
                    # paho-mqtt does not tell why the connection is gone (closed, reset or stopped broker), only that
                    # it is. This is an "Unspecified error". Any other reason (e.g. "Keep alive timeout") is logged.
                    is_unspecified = reason.getName() == "Unspecified error"
                    self.__logger.error(
                        "Connection to MQTT server (%s) lost%s. Reconnecting.",
                        broker,
                        "" if is_unspecified else f": {reason.getName()}",
                    )
                elif isinstance(exc.__context__, ConnectionRefusedError):
                    self.__logger.warning(
                        "Connection refused by MQTT server (%s). Retrying.",
                        broker,
                    )
                elif str(exc) == "Operation timed out":
                    # Raised by aiomqtt if the broker does not answer in time, e.g. when connecting or subscribing
                    self.__logger.warning(
                        "Connection to MQTT server (%s) timed out. Retrying.",
                        broker,
                    )
                elif isinstance(exc.__context__, OSError):
                    # Any other error of the socket, e.g. the hostname cannot be resolved or there is no route to the
                    # host. This must be tested after the timeout, because its context is a TimeoutError (an OSError).
                    self.__logger.warning(
                        "Connection to MQTT server (%s) failed: %s. Retrying.",
                        broker,
                        exc,
                    )
                else:
                    self.__logger.exception("Connection error. Retrying.")

    @staticmethod
    def _parse_event(item: DataEventDict) -> DatabaseRow:
        """
        Convert a Kraken data event to the parameters of the insert statement.

        Parameters
        ----------
        item: DataEventDict
            The event received from the MQTT broker

        Returns
        -------
        tuple of datetime, UUID, int and int or Decimal
            The timestamp, sensor uuid, sensor sid and value

        Raises
        ------
        KeyError, TypeError, ValueError
            If the event is malformed.
        """
        try:
            timestamp = datetime.fromtimestamp(float(item["timestamp"]), timezone.utc)
        except (OverflowError, OSError):
            # If there is a conversion error, we will use the current timestamp instead
            timestamp = datetime.now(timezone.utc)
        # str() makes sure, that a uuid, which is not a string, is rejected with a ValueError
        return timestamp, UUID(str(item["uuid"])), item.get("sid", 0), item["value"]

    @staticmethod
    async def _insert_rows(conn: asyncpg.Connection, rows: list[DatabaseRow]) -> dict[int, bool]:
        """
        Write rows to the database using a single round trip and a single transaction.

        Parameters
        ----------
        conn: asyncpg.Connection
            The database connection
        rows: list of tuple of datetime, UUID, int and int or Decimal
            The rows to be inserted into the database

        Returns
        -------
        dict of int and bool
            The indices of the rows, that were not inserted. The value is `True`, if the sensor is unknown or disabled,
            and `False`, if the row is already in the database.

        Raises
        ------
        asyncpg.exceptions.ConnectionDoesNotExistError
            If the connection is lost while writing or was closed by the database right before.
        """
        # The statement takes one array per column
        with closed_connection_as_lost():
            skipped = await conn.fetch(POSTGRES_STMS["insert_data"], *zip(*rows))
        return {record["idx"] - 1: record["is_unknown"] for record in skipped}  # The database starts counting at 1

    async def _insert_events(
        self, conn: asyncpg.Connection, events: list[DataEventDict], is_retry: bool = False
    ) -> None:
        """
        Write a batch of events to the database using a single round trip. Malformed events, duplicates and events of
        unknown or disabled sensors are dropped and logged.

        Parameters
        ----------
        conn: asyncpg.Connection
            The database connection
        events: list of DataEventDict
            The events to be inserted into the database
        is_retry: bool, default=False
            Set to `True`, if writing these events was tried before and interrupted, e.g. by a lost connection. The
            database may have stored them without the reply getting through, so events, that are already stored, are
            not reported as duplicates of the sender.
        """
        valid_events: list[DataEventDict] = []
        rows: list[DatabaseRow] = []
        for item in events:
            try:
                rows.append(self._parse_event(item))
                valid_events.append(item)
            except (KeyError, TypeError, ValueError):
                self.__logger.warning("Invalid data received (%s). Dropping it.", item)
        if not rows:
            return

        # The indices of the events, that were not inserted. True, if the sensor is unknown, False if it is a duplicate.
        skipped: dict[int, bool] = {}
        invalid: set[int] = set()
        try:
            skipped = await self._insert_rows(conn, rows)
        except (
            asyncpg.exceptions.DataError,
            asyncpg.exceptions.IntegrityConstraintViolationError,
        ):
            # At least one of the rows was rejected, and the database has rolled back the whole batch. Insert the rows
            # one by one to store the good ones and drop the bad ones.
            for index, row in enumerate(rows):
                try:
                    for is_unknown in (await self._insert_rows(conn, [row])).values():
                        skipped[index] = is_unknown
                except (
                    asyncpg.exceptions.DataError,
                    asyncpg.exceptions.IntegrityConstraintViolationError,  # e.g. a value that is NULL
                ):
                    invalid.add(index)

        for index, item in enumerate(valid_events):
            if index in invalid:
                self.__logger.warning("Invalid data received (%s). Dropping it.", item)
            elif index not in skipped:
                self.__logger.debug("Storing event: (%s).", item)
            elif skipped[index]:
                self.__logger.debug("Data of an unknown or disabled sensor received (%s). Dropping it.", item)
            elif is_retry:
                # The database may have stored the event, when the batch was written for the first time. This cannot be
                # told apart from a duplicate of the sender, but it is the likely reason and it is not worth a warning.
                self.__logger.debug(
                    "Data already stored, probably by the write that was interrupted (%s). Dropping it.", item
                )
            else:
                self.__logger.warning("Duplicate data received (%s). Dropping it.", item)

    @staticmethod
    async def _get_event(
        input_queue: asyncio.Queue[DataEventDict],
        batch: list[DataEventDict],
        connection_lost: asyncio.Future[None],
        timeout: float,
    ) -> None:
        """
        Wait for the next event and add it to the batch, but stop waiting as soon as the connection to the database is
        lost. The loss of an idle connection would otherwise go unnoticed until the next event arrives. Also stop
        waiting after the timeout, so the caller can check the connection.

        Parameters
        ----------
        input_queue: Queue of DataEventDict
            The queue to get the event from.
        batch: list of DataEventDict
            The list the event is added to. It is not changed, if the connection was lost or the time was up before.
        connection_lost: Future
            A future, that is done as soon as the connection to the database is lost.
        timeout: float
            The maximum time in seconds to wait for an event.
        """

        async def move_event() -> None:
            batch.append(await input_queue.get())

        get_event = asyncio.create_task(move_event())
        waiting: set[asyncio.Future] = {get_event, connection_lost}
        try:
            await asyncio.wait(waiting, timeout=timeout, return_when=asyncio.FIRST_COMPLETED)
        finally:
            # Stop waiting, if the connection was lost, the time is up or the consumer is shut down. This does not lose
            # an event, that arrives at the same time. An event is only removed from the queue when get() returns, so it
            # is either in the batch or left in the queue. Cancelling a task, that is done, does nothing.
            get_event.cancel()

    # pylint: disable=too-many-arguments,too-many-positional-arguments,too-many-statements
    async def mqtt_consumer(
        self,
        input_queue: asyncio.Queue[DataEventDict],
        database_config: DatabaseParams,
        worker_name: str,
        reconnect_interval: float = 3,
        max_batch_size: int = MAX_BATCH_SIZE,
    ) -> None:
        """
        A database worker that inserts the data read from the MQTT broker into the SQL database. If there is more than
        one event waiting in the queue, the events are written in batches to speed up working off a backlog.

        Parameters
        ----------
        input_queue: Queue of DataEventDict
            The event to be inserted into the database
        database_config: DatabaseParams
            A dictionary containing the database configuration parameters passed on to asyncpg.connect()
        worker_name: str
            A human-readable name for the worker used for logging.
        reconnect_interval: float
            Time in seconds between connection attempts.
        max_batch_size: int
            The maximum number of events written to the database in a single round trip.
        """
        batch: list[DataEventDict] = []
        self.__backlog.batches.append(batch)
        is_retry = False  # True, if writing the batch was interrupted, so the database may already have stored it
        previous_reconnect_attempt = asyncio.get_running_loop().time() - reconnect_interval
        while "not connected":
            # Wait for at least reconnect_interval before connecting again
            timeout = self._calculate_timeout(previous_reconnect_attempt, reconnect_interval)
            if round(timeout) > 0:  # Do not print '0 s' as this is confusing, Waiting for less than a second is OK.
                self.__logger.info("Delaying reconnect of '%s' by %.0f s.", worker_name, timeout)
            await asyncio.sleep(timeout)
            previous_reconnect_attempt = asyncio.get_running_loop().time()
            try:
                self.__logger.info(
                    "Connecting consumer (%s) to database at '%s:%i'.",
                    worker_name,
                    *database_config.host,
                )
                async with self.database_connector(
                    hostname=database_config.host[0],
                    port=database_config.host[1],
                    # A host, that drops all packets, does not answer the connection attempt either
                    timeout=database_config.command_timeout,
                    # This includes the command_timeout. Without it, a query to a host, that does not answer any more,
                    # never returns.
                    **database_config.model_dump(exclude={"host"}),
                ) as conn:
                    self.__logger.info(
                        "Successfully connected consumer (%s) to database at '%s:%i'.",
                        worker_name,
                        *database_config.host,
                    )
                    # The logger only writes to a database with the schema of its version, and never changes it. It
                    # checks again after each reconnect, the database may have been migrated in the meantime.
                    with closed_connection_as_lost():
                        await check_schema(conn)
                    # asyncpg does not raise an error, if the connection is lost while there is no query running, but
                    # it calls the termination listeners as soon as the connection is closed.
                    connection_lost = asyncio.get_running_loop().create_future()
                    conn.add_termination_listener(lambda _: connection_lost.set_result(None))
                    while "queue not done":
                        if not batch:
                            # only get new data if we have pushed everything to the DB
                            await self._get_event(input_queue, batch, connection_lost, IDLE_CHECK_INTERVAL)
                            # Do not wait for more data, but take everything that is already there
                            while batch and len(batch) < max_batch_size and not input_queue.empty():
                                batch.append(input_queue.get_nowait())
                        if connection_lost.done() or conn.is_closed():
                            # The connection was lost while waiting for events. asyncpg does not raise an error then,
                            # but rejects the next query with an InterfaceError.
                            self.__logger.error(
                                "Connection to database host (%s:%i) lost. Reconnecting.",
                                *database_config.host,
                            )
                            break
                        if not batch:
                            # There was no event for some time. A connection, that broke without the host closing it,
                            # e.g. because a cable was pulled, looks just like one, that works. It only shows when the
                            # database is asked for something, so ask it. The errors are the same as when writing.
                            with closed_connection_as_lost():
                                await conn.execute("SELECT 1", timeout=IDLE_CHECK_TIMEOUT)
                            continue
                        # TODO: catch asyncpg.exceptions.InvalidPasswordError
                        try:
                            await self._insert_events(conn, batch, is_retry)
                        except Exception:
                            # The batch is kept and written again, but there is no telling, whether the database has
                            # stored it or not, e.g. if the connection was lost before the reply arrived.
                            is_retry = True
                            raise
                        for _ in batch:
                            input_queue.task_done()
                        batch.clear()  # Get new events to publish
                        is_retry = False
            except SchemaVersionError as exc:
                # Wait for the database to be migrated by migrate.py, or for the logger to be updated. The events are
                # kept until then.
                self.__logger.error(
                    "Refusing to write to the database '%s' at '%s:%i'. %s Retrying.",
                    database_config.database,
                    *database_config.host,
                    exc,
                )
            except asyncpg.exceptions.ConnectionDoesNotExistError as exc:
                # The connection was lost during the handshake or while writing. asyncpg does not raise the error of the
                # socket, but chains it. If the database sent an error before closing the connection, e.g. because it is
                # shut down, that error is chained instead and tells the reason.
                reason = f": {exc.__cause__}" if isinstance(exc.__cause__, asyncpg.exceptions.PostgresError) else ""
                self.__logger.error(
                    "Connection to database host (%s:%i) lost%s. Reconnecting.",
                    *database_config.host,
                    reason,
                )
            except (
                asyncpg.exceptions.InterfaceError,
                asyncpg.exceptions.CannotConnectNowError,  # DB is reconnecting
                asyncpg.exceptions.InternalClientError,  # an unclassified error
                asyncpg.exceptions.PostgresError,  # Catch-all for Postgres errors
            ) as exc:
                self.__logger.error(
                    "Database connection (%s:%i) error: %s. Retrying.",
                    *database_config.host,
                    exc,
                )
            except ConnectionRefusedError:
                self.__logger.error(
                    "Connection refused by database host (%s:%i). Retrying.",
                    *database_config.host,
                )
            except ConnectionResetError:  # The connection was accepted, but reset before the database answered
                self.__logger.error(
                    "Connection reset by database host (%s:%i). Retrying.",
                    *database_config.host,
                )
            except OSError as exc:  # Raised while connecting, but also while writing to an established connection
                if isinstance(exc, TimeoutError):
                    # asyncpg raises a TimeoutError without a message, if the host does not answer in time, either
                    # while connecting or while running a query. It is an OSError, but there is no reason to report.
                    self.__logger.error(
                        "Connection to database host (%s:%i) timed out. Retrying.",
                        *database_config.host,
                    )
                elif isinstance(exc, ConnectionError) and str(exc) == "unexpected connection_lost() call":
                    # Raised by asyncpg, if the connection is closed, but not reset, before the host answered the
                    # request for an encrypted connection, e.g. by a proxy, that cannot reach the database. asyncpg
                    # does not use an exception of its own, so it can only be told apart by its message, which does
                    # not help the user. Should asyncpg ever change it, the error is reported as a socket error.
                    self.__logger.error(
                        "Connection closed by database host (%s:%i). Retrying.",
                        *database_config.host,
                    )
                else:
                    self.__logger.error(
                        "Socket error on the connection to the database (%s:%i): %s. Retrying.",
                        *database_config.host,
                        exc,
                    )

    async def migrate_database(self, login: DatabaseParams | None, reconnect_interval: float = 3) -> bool:
        """
        Apply the migrations of the sensor data database, like `migrate.py forward`, before the workers start. It uses
        the migration login, that owns the tables, and closes the connection afterwards. The workers use the login of
        the logger. Connecting is retried like the workers do, if the database cannot be reached or the connection is
        lost.

        Parameters
        ----------
        login: DatabaseParams or None
            The parameters of the connection with the migration login. None, if it is not set: the migrations are
            skipped, and the workers only write to a database at the schema of this version.
        reconnect_interval: float
            Time in seconds between connection attempts.

        Returns
        -------
        bool
            False, if the logger must stop, because a migration failed or the database refused a query. True otherwise.
            A login, that the database rejects, is logged once and tried again every `LOGIN_RETRY_INTERVAL` seconds.
        """
        if login is None:
            self.__logger.warning(
                "No migration login set (MIGRATION_DATABASE_USER, MIGRATION_DATABASE_PASSWORD). Skipping the migrations"
                " of the sensor data database. The logger only writes to it, if it is at the schema of this version."
            )
            return True
        previous_reconnect_attempt = asyncio.get_running_loop().time() - reconnect_interval
        login_error_logged = False
        while True:
            interval = LOGIN_RETRY_INTERVAL if login_error_logged else reconnect_interval
            timeout = self._calculate_timeout(previous_reconnect_attempt, interval)
            if round(timeout) > 0 and not login_error_logged:
                self.__logger.info("Delaying reconnect by %.0f s.", timeout)
            await asyncio.sleep(timeout)
            previous_reconnect_attempt = asyncio.get_running_loop().time()
            try:
                if not login_error_logged:
                    self.__logger.info("Connecting to the database at '%s:%i' to migrate it.", *login.host)
                # The command timeout only limits connecting, like migrate.py: a migration may take much longer than
                # writing data, and the lock is waited for as long as another instance migrates the database.
                async with self.database_connector(
                    hostname=login.host[0],
                    port=login.host[1],
                    timeout=login.command_timeout,
                    **login.model_dump(exclude={"host", "command_timeout"}),
                ) as conn:
                    await migrate(conn)
                return True
            except MigrationError as exc:
                self.__logger.critical("Cannot start the Kraken logger. %s", exc)
                return False
            except asyncpg.exceptions.InvalidAuthorizationSpecificationError as exc:
                # The database is reachable, but rejects the login. Only log the error once and try again less often.
                if not login_error_logged:
                    self.__logger.error(
                        "%s Retrying every %i s.", describe_database_error(exc, login.host), LOGIN_RETRY_INTERVAL
                    )
                    login_error_logged = True
            except MIGRATION_RETRY_ERRORS as exc:
                self.__logger.error("%s Retrying.", describe_database_error(exc, login.host))
            except asyncpg.exceptions.PostgresError as exc:
                self.__logger.critical("Cannot start the Kraken logger. %s", describe_database_error(exc, login.host))
                return False

    async def fill_rollups(self, login: DatabaseParams) -> None:
        """
        Fill the rollups with the data, that TimescaleDB does not refresh by itself, in the background, while the
        workers write the data, see rollups.py. It uses the migration login, that owns the rollups. A failure is logged,
        but does not stop the logger: the next start tries again.

        Parameters
        ----------
        login: DatabaseParams
            The parameters of the connection with the migration login
        """
        try:
            async with self.database_connector(
                hostname=login.host[0],
                port=login.host[1],
                timeout=login.command_timeout,
                **login.model_dump(exclude={"host", "command_timeout"}),
            ) as conn:
                await backfill(conn, progress_level=logging.DEBUG)
        except Exception as exc:  # pylint: disable=broad-exception-caught  # The rollups must not stop the logger
            reason = (
                describe_database_error(exc, login.host)
                if isinstance(exc, (asyncpg.exceptions.PostgresError, asyncpg.exceptions.InterfaceError, OSError))
                else repr(exc)
            )
            self.__logger.error("Cannot fill the rollups. %s The next start tries again.", reason)

    async def run(self, number_of_publishers: int = 5) -> int:
        """
        Start the daemon and keep it running through the while (True)
        loop. Execute shutdown() to kill it.

        Returns
        -------
        int
            The exit status of the process: 1, if the configuration is not usable or the database cannot be migrated, 0
            otherwise.
        """
        self.__logger.warning("#################################################")
        self.__logger.warning("Starting Kraken logger v%s...", __version__)
        self.__logger.warning("#################################################")

        # Catch signals and shutdown
        signals = (signal.SIGHUP, signal.SIGTERM, signal.SIGINT)
        for sig in signals:
            asyncio.get_running_loop().add_signal_handler(sig, lambda: asyncio.create_task(self.shutdown()))

        # Read the environment variables, the secret files (NAME_FILE) and the .env file
        try:
            # The log is already configured, its settings are only checked
            mqtt_settings, database_settings, migration_settings, queue_settings, log_settings = load_settings(
                MqttSettings, DatabaseSettings, StartupMigrationLoginSettings, QueueSettings, LogSettings
            )
        except SettingsError as exc:
            # Missing or invalid settings, all of them at once: there is nothing to retry. The message names the
            # variables, but not their values, which might be secrets.
            self.__logger.critical("Cannot start the Kraken logger. %s", exc)
            return 1
        if log_settings.log_level is None:
            self.__logger.warning("LOG_LEVEL is neither the name of a log level nor a number. Using INFO instead.")
        mqtt_config: MQTTParams = mqtt_settings.parameters()
        database_config: DatabaseParams = database_settings.parameters()

        if mqtt_config.tls_insecure and any(broker.tls for broker in mqtt_config.hosts):
            self.__logger.warning(
                "MQTT_TLS_INSECURE is set: the certificates of the MQTT brokers are not checked. Use it for testing"
                " only."
            )

        if mqtt_config.identifier is None:
            self.__logger.warning(
                "No MQTT client id set. Durable queues cannot be enabled. Events will be lost when "
                "the logger disconnects from the MQTT server."
            )
        else:
            self.__logger.info("MQTT persistence enabled. Using unique client id: '%s'.", mqtt_config.identifier)

        try:
            load_migrations()  # The workers check the schema of the database with them
        except MigrationError as exc:
            self.__logger.critical("Cannot start the Kraken logger. %s", exc)
            return 1
        migration_login = migration_settings.parameters(database_settings)
        if not await self.migrate_database(migration_login):
            return 1

        if queue_settings.directory is not None:
            self.__backlog.load(queue_settings.directory)
        message_queue = self.__backlog.queue

        async with asyncio.TaskGroup() as task_group:
            # Remove the saved events, as soon as they are in the database
            task_group.create_task(self.__backlog.clear_when_written())

            if migration_login is not None:
                task_group.create_task(self.fill_rollups(migration_login))

            for i in range(number_of_publishers):
                task_group.create_task(
                    self.mqtt_consumer(message_queue, database_config, worker_name=f"MQTT consumer {i}")
                )

            # Start the MQTT producer
            self.__producer = task_group.create_task(
                self.mqtt_producer(output_queue=message_queue, mqtt_config=mqtt_config)
            )

        return 0

    async def shutdown(self):
        """
        Stops the daemon and gracefully disconnect from all clients. The queued events are written to the database or
        saved for the next start. Calling it again stops waiting for the database.
        """
        self.__logger.warning("#################################################")
        self.__logger.warning("Stopping Daemon...")
        self.__logger.warning("#################################################")

        is_waiting, self.__is_stopping = not self.__is_stopping, True
        if self.__producer is not None:
            # Stop receiving events. If the broker does not close the connection in time, the next attempt stops waiting
            while not self.__producer.done():
                self.__producer.cancel()
                await asyncio.wait({self.__producer}, timeout=SHUTDOWN_DISCONNECT_TIMEOUT)
            await self.__backlog.write_or_save(SHUTDOWN_WRITE_TIMEOUT if is_waiting else None)

        # Get all running tasks
        tasks = [t for t in asyncio.all_tasks() if t is not asyncio.current_task()]
        # and stop them
        [task.cancel() for task in tasks]  # pylint: disable=expression-not-assigned
        # finally wait for all of them to terminate. The results are collected, because gather() would otherwise raise
        # as soon as the first task is cancelled, while the other tasks are still cleaning up.
        results = await asyncio.gather(*tasks, return_exceptions=True)
        for result in results:
            # We want to log all exceptions on shutdown, except the asyncio.CancelledError, which is the expected result
            # and not an Exception
            if isinstance(result, Exception):
                self.__logger.error("Error while reaping tasks during shutdown", exc_info=result)


async def main() -> int:
    """
    The main (infinite) loop, that runs until Kraken has shut down.

    Returns
    -------
    int
        The exit status of the process: 0 after a shutdown by a signal, 1, if the configuration is not usable.
    """
    daemon = DatabaseLogger()
    try:
        return await daemon.run()
    except asyncio.CancelledError:
        # Swallow that error, because this is the root task, there is nothing
        # cancel above it.
        return 0


def configure_logging() -> None:
    """Configure the log with the level of the settings (LOG_LEVEL). `DatabaseLogger.run()` reports an unknown one."""
    logging.basicConfig(
        format="%(asctime)s.%(msecs)03d %(levelname)-8s %(message)s",
        level=LogSettings.read_level(),
        datefmt="%Y-%m-%d %H:%M:%S",
    )


if __name__ == "__main__":
    # Report all mistakes managing asynchronous resources.
    warnings.simplefilter("always", ResourceWarning)
    configure_logging()

    sys.exit(asyncio.run(main(), debug=False))
