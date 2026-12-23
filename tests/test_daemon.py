"""
Tests for starting and stopping the database logger.
"""

import asyncio
import logging
import os
import runpy
import signal
import warnings

import pytest

import database_logger
from database_logger import DatabaseLogger, main
from settings_sources import FileSecretsSource
from tests.helpers import TEST_TIMEOUT
from typedefs import DatabaseParams, MQTTParams

ENVIRONMENT_VARIABLES = (
    "LOG_LEVEL",
    "LOG_LEVEL_FILE",
    "DATABASE_COMMAND_TIMEOUT",
    "DATABASE_COMMAND_TIMEOUT_FILE",
    "DATABASE_HOST",
    "DATABASE_HOST_FILE",
    "DATABASE_NAME",
    "DATABASE_NAME_FILE",
    "DATABASE_PASSWORD",
    "DATABASE_PASSWORD_FILE",
    "DATABASE_USER",
    "DATABASE_USER_FILE",
    "MQTT_CLIENT_ID",
    "MQTT_TLS_INSECURE",
    "MQTT_CLIENT_ID_FILE",
    "MQTT_CLIENT_PASSWORD",
    "MQTT_CLIENT_PASSWORD_FILE",
    "MQTT_CLIENT_USER",
    "MQTT_CLIENT_USER_FILE",
    "MQTT_HOST",
    "MQTT_HOST_FILE",
    "QUEUE_DIRECTORY",
    "QUEUE_DIRECTORY_FILE",
    "MIGRATION_DATABASE_USER",
    "MIGRATION_DATABASE_USER_FILE",
    "MIGRATION_DATABASE_PASSWORD",
    "MIGRATION_DATABASE_PASSWORD_FILE",
)

# The beginning of the message, if the settings are missing or invalid
CANNOT_START = "Cannot start the Kraken logger. Invalid settings:"

BANNER = "#################################################"


class Workers:  # pylint: disable=too-few-public-methods
    """
    Replaces the producer and the consumers of the logger and records the parameters they are started with. The
    migrations and the filling of the rollups at startup are replaced as well, they record the migration login.

    Parameters
    ----------
    stop_signal: signal.Signals, optional
        If set, the workers run until they are cancelled, and the producer sends this signal to the process, when it is
        started. Otherwise, the workers return immediately.
    """

    def __init__(self, monkeypatch, stop_signal: signal.Signals | None = None):
        self.__stop_signal = stop_signal
        self.consumers: list[tuple[asyncio.Queue, DatabaseParams, str]] = []
        self.producers: list[tuple[asyncio.Queue, MQTTParams]] = []
        self.migration_logins: list[DatabaseParams | None] = []
        self.rollup_logins: list[DatabaseParams] = []
        self.cancelled = 0
        monkeypatch.setattr(DatabaseLogger, "mqtt_consumer", self.__mqtt_consumer)
        monkeypatch.setattr(DatabaseLogger, "mqtt_producer", self.__mqtt_producer)
        monkeypatch.setattr(DatabaseLogger, "migrate_database", self.__migrate_database)
        monkeypatch.setattr(DatabaseLogger, "fill_rollups", self.__fill_rollups)

    async def __migrate_database(self, login: DatabaseParams | None) -> bool:
        self.migration_logins.append(login)
        return True

    async def __fill_rollups(self, login: DatabaseParams) -> None:
        self.rollup_logins.append(login)

    async def __work(self) -> None:
        if self.__stop_signal is None:
            return
        try:
            # The timeout fails the test, if the logger does not shut down
            await asyncio.wait_for(asyncio.Event().wait(), TEST_TIMEOUT)
        except asyncio.CancelledError:
            self.cancelled += 1
            raise

    async def __mqtt_consumer(self, input_queue: asyncio.Queue, database_config: DatabaseParams, worker_name: str):
        self.consumers.append((input_queue, database_config, worker_name))
        await self.__work()

    async def __mqtt_producer(self, mqtt_config: MQTTParams, output_queue: asyncio.Queue):
        self.producers.append((output_queue, mqtt_config))
        if self.__stop_signal is not None:
            os.kill(os.getpid(), self.__stop_signal)
        await self.__work()


@pytest.fixture(name="environment")
def fixture_environment(monkeypatch, tmp_path) -> pytest.MonkeyPatch:
    """
    Set the environment variables, that are required to start the logger, and remove the optional ones. There is no
    .env file, and the secret files, that could not be read, are forgotten.
    """
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(FileSecretsSource, "_reported", set())
    for name in ENVIRONMENT_VARIABLES:
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("MQTT_HOST", "broker1,broker2:1884")
    monkeypatch.setenv("DATABASE_HOST", "database")
    monkeypatch.setenv("DATABASE_USER", "user")
    monkeypatch.setenv("DATABASE_PASSWORD", "secret")
    return monkeypatch


def get_log(caplog) -> list[tuple[int, str]]:
    """Get the log level and the message of everything logged by the logger."""
    return [(record.levelno, record.getMessage()) for record in caplog.records if record.name == "database_logger"]


def test_run_starts_workers(environment, caplog):
    """
    Test that the logger reads its configuration from the environment and starts the producer and the consumers, which
    share a queue.
    """
    workers = Workers(environment)

    with caplog.at_level(logging.INFO):
        assert asyncio.run(DatabaseLogger().run()) == 0

    mqtt_config = MQTTParams(hosts="broker1,broker2:1884", identifier=None, username=None, password=None)
    database_config = DatabaseParams(
        host="database:5432", username="user", password="secret", database="sensors", command_timeout=60
    )
    assert [config for _, config in workers.producers] == [mqtt_config]
    assert [(config, name) for _, config, name in workers.consumers] == [
        (database_config, f"MQTT consumer {i}") for i in range(5)
    ]
    queues = [queue for queue, *_ in workers.producers + workers.consumers]
    assert all(queue is queues[0] for queue in queues)
    assert workers.migration_logins == [None]
    assert get_log(caplog) == [
        (logging.WARNING, BANNER),
        (logging.WARNING, f"Starting Kraken logger v{database_logger.__version__}..."),
        (logging.WARNING, BANNER),
        (
            logging.WARNING,
            "No MQTT client id set. Durable queues cannot be enabled. Events will be lost when the logger disconnects "
            "from the MQTT server.",
        ),
    ]


@pytest.mark.parametrize(
    ["hosts", "value", "insecure", "warns"],
    [
        ["mqtts://broker1", None, False, False],  # The certificate is checked by default
        ["mqtts://broker1", "false", False, False],
        ["broker1,mqtts://broker2", "true", True, True],
        ["broker1,broker2", "true", True, False],  # There is no certificate to check
    ],
)
# pylint: disable-next=too-many-arguments,too-many-positional-arguments
def test_run_without_checking_the_certificates(hosts, value, insecure, warns, environment, caplog):
    """
    Test that the logger warns, if the certificates of the brokers are not checked.
    """
    environment.setenv("MQTT_HOST", hosts)
    if value is not None:
        environment.setenv("MQTT_TLS_INSECURE", value)
    workers = Workers(environment)

    asyncio.run(DatabaseLogger().run())

    assert [config.tls_insecure for _, config in workers.producers] == [insecure]
    assert any("MQTT_TLS_INSECURE" in message for _, message in get_log(caplog)) == warns


def test_run_with_optional_settings(environment, tmp_path, caplog):
    """
    Test the optional settings of the logger and that the credentials can be read from secrets files.
    """
    for name, secret in (
        ("MQTT_CLIENT_PASSWORD", "mqtt secret"),
        ("DATABASE_PASSWORD", "database secret"),
        ("MIGRATION_DATABASE_PASSWORD", "owner secret"),
    ):
        secret_file = tmp_path / name.lower()
        secret_file.write_text(f"{secret}\n", encoding="utf-8")
        environment.setenv(f"{name}_FILE", str(secret_file))
    environment.setenv("MQTT_CLIENT_ID", "kraken-logger")
    environment.setenv("MQTT_CLIENT_USER", "mqtt user")
    environment.setenv("DATABASE_HOST", "database:5433")
    environment.setenv("DATABASE_NAME", "kraken")
    environment.setenv("DATABASE_COMMAND_TIMEOUT", "7.5")
    environment.setenv("MIGRATION_DATABASE_USER", "owner")
    workers = Workers(environment)

    with caplog.at_level(logging.INFO):
        asyncio.run(DatabaseLogger().run(number_of_publishers=2))

    assert [config for _, config in workers.producers] == [
        MQTTParams(
            hosts="broker1,broker2:1884", identifier="kraken-logger", username="mqtt user", password="mqtt secret"
        )
    ]
    assert [(config, name) for _, config, name in workers.consumers] == [
        (
            DatabaseParams(
                host="database:5433",
                username="user",
                password="database secret",
                database="kraken",
                command_timeout=7.5,
            ),
            f"MQTT consumer {i}",
        )
        for i in range(2)
    ]
    # The migrations use the database of the logger with the migration login
    assert workers.migration_logins == [
        DatabaseParams(
            host="database:5433", username="owner", password="owner secret", database="kraken", command_timeout=7.5
        )
    ]
    assert get_log(caplog)[3:] == [(logging.INFO, "MQTT persistence enabled. Using unique client id: 'kraken-logger'.")]


@pytest.mark.parametrize("value", [None, ""])
@pytest.mark.parametrize("name", ["MQTT_HOST", "DATABASE_HOST", "DATABASE_USER", "DATABASE_PASSWORD"])
def test_run_without_required_setting(name, value, environment, caplog):
    """
    Test that the logger reports a required setting, that is missing or empty, and does not start. It returns a non-zero
    exit status, so that a supervisor does not take this for a clean shutdown.
    """
    if value is None:
        environment.delenv(name)
    else:
        environment.setenv(name, value)
    workers = Workers(environment)

    assert asyncio.run(main()) == 1

    assert not workers.producers
    assert not workers.consumers
    assert get_log(caplog)[3:] == [(logging.CRITICAL, f"{CANNOT_START}\n  {name}: not set")]
    assert caplog.records[3].exc_info is None


INVALID_HOST = "is not a valid hostname or hostname:port. It is not shown, because it might contain a password."
MQTT_CREDENTIALS = "Credentials belong in MQTT_CLIENT_USER and MQTT_CLIENT_PASSWORD."
DATABASE_CREDENTIALS = "Credentials belong in DATABASE_USER and DATABASE_PASSWORD."


@pytest.mark.parametrize(
    ["name", "value", "reason"],
    [
        ["MQTT_HOST", "broker1,", "Host 2 of the list is empty."],
        ["MQTT_HOST", "my_broker", f"The host {INVALID_HOST} {MQTT_CREDENTIALS}"],
        ["MQTT_HOST", "broker1, -broker2,broker3", f"Host 2 of the list {INVALID_HOST} {MQTT_CREDENTIALS}"],
        ["MQTT_HOST", ":1883", f"The host {INVALID_HOST} {MQTT_CREDENTIALS}"],
        ["MQTT_HOST", "broker1,bro^ker2", f"Host 2 of the list {INVALID_HOST} {MQTT_CREDENTIALS}"],
        ["MQTT_HOST", "broker:65536", f"The host {INVALID_HOST} {MQTT_CREDENTIALS}"],
        ["MQTT_HOST", "broker1:1883,broker2:99999", f"Host 2 of the list {INVALID_HOST} {MQTT_CREDENTIALS}"],
        ["DATABASE_HOST", "data_base", f"The host {INVALID_HOST} {DATABASE_CREDENTIALS}"],
        ["DATABASE_HOST", "database:99999", f"The host {INVALID_HOST} {DATABASE_CREDENTIALS}"],
        ["DATABASE_HOST", "database:", f"The host {INVALID_HOST} {DATABASE_CREDENTIALS}"],
        ["DATABASE_HOST", "database1,database2", f"The host {INVALID_HOST} {DATABASE_CREDENTIALS}"],
        ["DATABASE_COMMAND_TIMEOUT", "1 min", "Input should be a valid number, unable to parse string as a number"],
        ["DATABASE_COMMAND_TIMEOUT", "0", "Input should be greater than 0"],
        ["DATABASE_COMMAND_TIMEOUT", "-60", "Input should be greater than 0"],
        ["DATABASE_COMMAND_TIMEOUT", "inf", "Input should be a finite number"],
    ],
)
def test_run_with_invalid_setting(name, value, reason, environment, caplog):
    """
    Test that the logger reports a setting, that is not valid, the same way as a missing one and does not start.
    """
    environment.setenv(name, value)
    workers = Workers(environment)

    assert asyncio.run(main()) == 1

    assert not workers.producers
    assert not workers.consumers
    assert get_log(caplog)[3:] == [(logging.CRITICAL, f"{CANNOT_START}\n  {name}: {reason}")]
    assert caplog.records[3].exc_info is None


@pytest.mark.parametrize("name", ["MQTT_CLIENT_ID", "MQTT_CLIENT_USER", "MQTT_CLIENT_PASSWORD", "DATABASE_NAME"])
def test_run_with_empty_optional_setting(name, environment):
    """
    Test that an empty optional setting is not set, so that its default is used.
    """
    environment.setenv(name, "")
    environment.setenv("DATABASE_COMMAND_TIMEOUT", "")
    workers = Workers(environment)

    assert asyncio.run(main()) == 0

    assert [config for _, config in workers.producers] == [
        MQTTParams(hosts="broker1,broker2:1884", identifier=None, username=None, password=None)
    ]
    assert workers.consumers[0][1] == DatabaseParams(
        host="database", username="user", password="secret", database="sensors", command_timeout=60
    )


@pytest.mark.parametrize(
    ["name", "value"],
    [
        ["MQTT_HOST", "kraken:{secret}@broker:1883"],
        ["MQTT_HOST", "mqtt://kraken:{secret}@broker"],
        ["MQTT_HOST", "mqtts://kraken:{secret}@broker"],
        ["MQTT_HOST", "{secret}://broker"],
        ["MQTT_HOST", "{secret}@broker"],
        ["MQTT_HOST", "kraken:{secret}"],
        ["MQTT_HOST", "kraken:{secret}:1883"],
        ["MQTT_HOST", "broker:{secret}"],
        ["MQTT_HOST", "broker:1883:{secret}"],
        ["MQTT_HOST", "broker1,kraken:{secret}@broker2:1883"],
        ["MQTT_HOST", "broker1, kraken:{secret}"],
        ["MQTT_HOST", "kraken:{secret}@broker1,broker2"],
        ["MQTT_HOST", "kraken:{secret}@broker1,kraken:{secret}@broker2"],
        ["MQTT_HOST", "broker?password={secret}"],
        ["MQTT_HOST", "broker:1883/{secret}"],
        ["MQTT_HOST", "broker {secret}"],
        ["MQTT_HOST", "{secret}:99999"],
        ["MQTT_HOST", "broker1,_{secret}"],
        ["DATABASE_HOST", "postgres://kraken:{secret}@database:5432/sensors"],
        ["DATABASE_HOST", "postgresql://database/sensors?user=kraken&password={secret}"],
        ["DATABASE_HOST", "kraken:{secret}@database"],
        ["DATABASE_HOST", "{secret}@database"],
        ["DATABASE_HOST", "kraken:{secret}"],
        ["DATABASE_HOST", "database:{secret}"],
        ["DATABASE_HOST", "database:5432:{secret}"],
        ["DATABASE_HOST", "host=database password={secret}"],
        ["DATABASE_HOST", "database,{secret}"],
        ["DATABASE_HOST", "{secret}:99999"],
        ["DATABASE_HOST", "_{secret}"],
    ],
)
# The first passwords only have characters, that are allowed in a hostname or a port. The comma splits the list of MQTT
# hosts.
@pytest.mark.parametrize(
    "secret", ["hunter2", "1234567", "s3cr3t-key.w0rd_", "p@ss:w0rd/#1", "hunt3r,w1dget", "päss wörd"]
)
def test_run_does_not_log_credentials_in_host_setting(name, value, secret, environment, caplog):
    """
    Test that a password, that was put into the host setting, e.g. as a URL, is not written to the log.
    """
    environment.setenv(name, value.format(secret=secret))
    workers = Workers(environment)

    with caplog.at_level(logging.DEBUG):
        asyncio.run(main())

    assert not workers.producers
    assert not workers.consumers
    assert [level for level, _ in get_log(caplog)[3:]] == [logging.CRITICAL]
    assert get_log(caplog)[3][1].startswith(f"{CANNOT_START}\n  {name}: ")
    assert caplog.records[3].exc_info is None
    # A password with a comma is cut in two, when the list of MQTT hosts is split
    for part in [secret, *secret.split(",")]:
        assert part not in caplog.text


def test_run_reports_all_invalid_settings(environment, caplog):
    """
    Test that all settings, that are missing or not valid, are reported at once, each on its own line, without their
    values.
    """
    environment.setenv("MQTT_HOST", "kraken:hunter2@broker")
    environment.delenv("DATABASE_USER")
    environment.setenv("DATABASE_COMMAND_TIMEOUT", "0")
    workers = Workers(environment)

    assert asyncio.run(main()) == 1

    assert not workers.producers
    assert not workers.consumers
    assert get_log(caplog)[3:] == [
        (
            logging.CRITICAL,
            f"{CANNOT_START}\n"
            f"  MQTT_HOST: The host {INVALID_HOST} {MQTT_CREDENTIALS}\n"
            "  DATABASE_COMMAND_TIMEOUT: Input should be greater than 0\n"
            "  DATABASE_USER: not set",
        )
    ]
    assert "hunter2" not in caplog.text


def missing_secret_file(_path):
    """A secrets file, that does not exist."""
    return "No such file or directory"


def secret_directory(path):
    """A directory in place of the secrets file."""
    path.mkdir()
    return "Is a directory"


def binary_secret_file(path):
    """A secrets file, that is not a text file."""
    path.write_bytes(b"my secret\xff\n")
    return "UnicodeDecodeError"


SECRETS = ["MQTT_CLIENT_USER", "MQTT_CLIENT_PASSWORD", "DATABASE_USER", "DATABASE_PASSWORD"]
# The other half of the optional login of the broker, that must be set as well. The login of the database is always set.
MQTT_LOGIN_PARTNER = {"MQTT_CLIENT_USER": "MQTT_CLIENT_PASSWORD", "MQTT_CLIENT_PASSWORD": "MQTT_CLIENT_USER"}


def set_secret(environment: pytest.MonkeyPatch, name: str, value: str) -> None:
    """Set the secret `name`, and the other half of the login of the broker, if it is a part of it."""
    environment.setenv(name, value)
    if name in MQTT_LOGIN_PARTNER:
        environment.setenv(MQTT_LOGIN_PARTNER[name], "the other half of the login")


@pytest.mark.parametrize("name", SECRETS)
@pytest.mark.parametrize("create_secret_file", [missing_secret_file, secret_directory, binary_secret_file])
def test_run_with_unreadable_secret_file(name, create_secret_file, environment, tmp_path, caplog):
    """
    Test that a secrets file, that cannot be read, is ignored with a warning, and that the setting is read from the
    environment variable in its place. The content of the file must not be logged.
    """
    secret_file = tmp_path / "my_secret_file"
    reason = create_secret_file(secret_file)
    environment.setenv(f"{name}_FILE", str(secret_file))
    set_secret(environment, name, "from the environment")
    workers = Workers(environment)

    assert asyncio.run(main()) == 0

    mqtt_config, database_config = workers.producers[0][1], workers.consumers[0][1]
    assert "from the environment" in (
        mqtt_config.username,
        mqtt_config.password,
        database_config.username,
        database_config.password,
    )
    assert [
        (record.levelno, record.getMessage()) for record in caplog.records if record.name == "settings_sources"
    ] == [
        (
            logging.WARNING,
            f"Ignoring {name}_FILE: cannot read {secret_file} ({reason}). Using {name} instead.",
        )
    ]
    assert "my secret" not in caplog.text
    assert "0xff" not in caplog.text


@pytest.mark.parametrize("name", [name for name in ENVIRONMENT_VARIABLES if not name.endswith("_FILE")])
def test_run_with_unreadable_file_of_an_unset_setting(name, environment, tmp_path, caplog):
    """
    Test that the logger does not start, if the file of any setting cannot be read and the environment variable is not
    set either.
    """
    environment.setenv(f"{name}_FILE", str(tmp_path / "my_secret_file"))
    environment.delenv(name, raising=False)
    workers = Workers(environment)

    assert asyncio.run(main()) == 1

    assert not workers.producers
    assert not workers.consumers
    ((level, message),) = get_log(caplog)[3:]
    assert level == logging.CRITICAL
    assert message.startswith(f"{CANNOT_START}\n  {name}: {name}_FILE is set, but ")


def test_run_with_an_unknown_log_level(environment, caplog):
    """
    Test that the logger starts with an unknown log level, and logs a warning.
    """
    environment.setenv("LOG_LEVEL", "unknown")
    workers = Workers(environment)

    assert asyncio.run(main()) == 0

    assert len(workers.producers) == 1
    level, message = get_log(caplog)[3]
    assert level == logging.WARNING
    assert message.startswith("LOG_LEVEL ")


@pytest.mark.parametrize("name", SECRETS)
def test_run_with_empty_secret_file_setting(name, environment):
    """
    Test that an empty setting for a secrets file is not set, so that the secret is read from the environment variable.
    """
    environment.setenv(f"{name}_FILE", "")
    set_secret(environment, name, "from the environment")
    workers = Workers(environment)

    assert asyncio.run(main()) == 0

    assert len(workers.producers) == 1


def test_run_reads_dotenv_file(environment, tmp_path):
    """
    Test that the settings are also read from a .env file in the working directory, and that the environment takes
    precedence.
    """
    environment.delenv("DATABASE_USER")
    (tmp_path / "password").write_text("password from the file\n", encoding="utf-8")
    (tmp_path / ".env").write_text(
        "DATABASE_USER=user from the dotenv file\n"
        "DATABASE_HOST=database.example\n"
        f"DATABASE_PASSWORD_FILE={tmp_path / 'password'}\n",
        encoding="utf-8",
    )
    workers = Workers(environment)

    assert asyncio.run(main()) == 0

    assert workers.consumers[0][1] == DatabaseParams(
        host="database",
        username="user from the dotenv file",
        password="password from the file",
        database="sensors",
        command_timeout=60,
    )


@pytest.mark.parametrize("stop_signal", [signal.SIGHUP, signal.SIGTERM, signal.SIGINT])
def test_signal_shuts_down_logger(stop_signal, environment, caplog):
    """
    Test that the logger cancels its workers and returns the exit status of a clean shutdown, if it is told to stop by
    a signal.
    """
    workers = Workers(environment, stop_signal=stop_signal)

    assert asyncio.run(main()) == 0

    assert len(workers.producers) == 1
    assert len(workers.consumers) == 5
    assert workers.cancelled == 6
    assert get_log(caplog)[-3:] == [
        (logging.WARNING, BANNER),
        (logging.WARNING, "Stopping Daemon..."),
        (logging.WARNING, BANNER),
    ]


def test_shutdown_cancels_all_other_tasks(caplog):
    """
    Test that `shutdown()` cancels every task but the one, that calls it.
    """

    async def scenario() -> list[bool]:
        tasks = [asyncio.create_task(asyncio.Event().wait()) for _ in range(3)]
        await asyncio.sleep(0)  # Start the tasks
        await DatabaseLogger().shutdown()
        return [task.cancelled() for task in tasks]

    assert asyncio.run(scenario()) == [True, True, True]
    assert [record.levelno for record in caplog.records] == [logging.WARNING] * 3


def test_shutdown_without_tasks(caplog):
    """
    Test that `shutdown()` does not fail, if there is nothing to cancel.
    """
    asyncio.run(DatabaseLogger().shutdown())

    assert [record.levelno for record in caplog.records] == [logging.WARNING] * 3


def test_shutdown_waits_for_all_tasks(caplog):
    """
    Test that `shutdown()` does not return, before every task is done. One task is done as soon as it is cancelled, the
    other one needs a few iterations of the event loop to clean up, like a consumer, that closes its connection.
    """
    cleaned_up = []

    async def slow_cleanup() -> None:
        try:
            await asyncio.Event().wait()
        finally:
            for _ in range(5):
                await asyncio.sleep(0)
            cleaned_up.append(True)

    async def scenario() -> list[bool]:
        tasks = [asyncio.create_task(asyncio.Event().wait()), asyncio.create_task(slow_cleanup())]
        await asyncio.sleep(0)  # Start the tasks
        await DatabaseLogger().shutdown()
        return [task.done() for task in tasks]

    assert asyncio.run(scenario()) == [True, True]
    assert cleaned_up == [True]
    assert [record.levelno for record in caplog.records] == [logging.WARNING] * 3


def test_shutdown_logs_errors_of_tasks(caplog):
    """
    Test that every error raised by a task, while it is cancelled, is logged and does not stop the shutdown. The tasks
    fail after the task, that is cancelled without an error, is done.
    """

    async def failing_cleanup(error: Exception) -> None:
        try:
            await asyncio.Event().wait()
        finally:
            await asyncio.sleep(0)
            raise error

    async def scenario() -> list[bool]:
        tasks = [
            asyncio.create_task(asyncio.Event().wait()),
            asyncio.create_task(failing_cleanup(RuntimeError("cleanup failed"))),
            asyncio.create_task(failing_cleanup(OSError("connection lost"))),
        ]
        await asyncio.sleep(0)  # Start the tasks
        await DatabaseLogger().shutdown()
        return [task.done() for task in tasks]

    assert asyncio.run(scenario()) == [True, True, True]

    errors = caplog.records[3:]
    assert [record.getMessage() for record in errors] == ["Error while reaping tasks during shutdown"] * 2
    assert [record.levelno for record in errors] == [logging.ERROR] * 2
    # The order of the errors is not defined, because asyncio.all_tasks() returns a set
    assert sorted(repr(record.exc_info[1]) for record in errors) == [
        "OSError('connection lost')",
        "RuntimeError('cleanup failed')",
    ]


def test_shutdown_can_be_cancelled():
    """
    Test that `shutdown()` does not swallow its own cancellation, e.g. if a second signal starts another shutdown, which
    then waits for the tasks instead.
    """
    loop = asyncio.new_event_loop()
    try:
        worker = loop.create_task(asyncio.Event().wait())
        shutdown = loop.create_task(DatabaseLogger().shutdown())
        loop.call_soon(shutdown.cancel)  # Runs, when the shutdown is waiting for the worker
        with pytest.raises(asyncio.CancelledError):
            loop.run_until_complete(shutdown)
        assert worker.cancelled()
    finally:
        loop.close()


@pytest.mark.parametrize(
    ["log_level", "result"],
    [
        [None, logging.INFO],
        ["debug", logging.DEBUG],
        ["30", logging.WARNING],
        ["unknown", logging.INFO],
        ["unreadable file", logging.INFO],
    ],
)
def test_entry_point(log_level, result, environment, tmp_path, caplog):
    """
    Test running the logger as a script: It sets up the logging with the log level of the environment and runs the
    logger until it returns, then exits with the status returned by the logger. If the log level is unknown
    or cannot be read, it is INFO. Here, the logger returns immediately, because the MQTT broker is not configured.
    """
    environment.delenv("MQTT_HOST")
    if log_level == "unreadable file":
        environment.setenv("LOG_LEVEL_FILE", str(tmp_path / "missing"))
    elif log_level is not None:
        environment.setenv("LOG_LEVEL", log_level)
    logging_config = []
    environment.setattr(logging, "basicConfig", lambda **kwargs: logging_config.append(kwargs))

    with warnings.catch_warnings():  # Undo the changes of the script, when done
        with pytest.raises(SystemExit) as exit_info:
            runpy.run_path(database_logger.__file__, run_name="__main__")
        resource_warning_filter = warnings.filters[0]

    # The configuration is not usable, so the process must not exit with the status of a clean shutdown
    assert exit_info.value.code == 1
    assert [config["level"] for config in logging_config] == [result]
    # Mistakes managing asynchronous resources must always be reported
    assert resource_warning_filter[0] == "always"
    assert resource_warning_filter[2] is ResourceWarning
    assert [(record.name, record.levelno) for record in caplog.records] == [("__main__", logging.WARNING)] * 3 + [
        ("__main__", logging.CRITICAL)
    ]
    assert caplog.records[3].getMessage().startswith(f"{CANNOT_START}\n  MQTT_HOST: not set")
