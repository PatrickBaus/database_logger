"""
Tests for starting and stopping the database logger.
"""

import asyncio
import errno
import logging
import os
import runpy
import signal
import warnings

import pytest

import database_logger
from database_logger import DatabaseLogger, main
from tests.helpers import TEST_TIMEOUT
from typedefs import DatabaseParams, MQTTParams

ENVIRONMENT_VARIABLES = (
    "APPLICATION_LOG_LEVEL",
    "DATABASE_COMMAND_TIMEOUT",
    "DATABASE_HOST",
    "DATABASE_NAME",
    "DATABASE_PASSWORD",
    "DATABASE_PASSWORD_FILE",
    "DATABASE_USER",
    "DATABASE_USER_FILE",
    "MQTT_CLIENT_ID",
    "MQTT_CLIENT_PASSWORD",
    "MQTT_CLIENT_PASSWORD_FILE",
    "MQTT_CLIENT_USER",
    "MQTT_CLIENT_USER_FILE",
    "MQTT_HOST",
)

BANNER = "#################################################"


class Workers:  # pylint: disable=too-few-public-methods
    """
    Replaces the producer and the consumers of the logger and records the parameters they are started with.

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
        self.cancelled = 0
        monkeypatch.setattr(DatabaseLogger, "mqtt_consumer", self.__mqtt_consumer)
        monkeypatch.setattr(DatabaseLogger, "mqtt_producer", self.__mqtt_producer)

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
def fixture_environment(monkeypatch) -> pytest.MonkeyPatch:
    """
    Set the environment variables, that are required to start the logger, and remove the optional ones.
    """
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


def test_run_with_optional_settings(environment, tmp_path, caplog):
    """
    Test the optional settings of the logger and that the credentials can be read from secrets files.
    """
    for name, secret in (("MQTT_CLIENT_PASSWORD", "mqtt secret"), ("DATABASE_PASSWORD", "database secret")):
        secret_file = tmp_path / name.lower()
        secret_file.write_text(f"{secret}\n", encoding="utf-8")
        environment.setenv(f"{name}_FILE", str(secret_file))
    environment.setenv("MQTT_CLIENT_ID", "kraken-logger")
    environment.setenv("MQTT_CLIENT_USER", "mqtt user")
    environment.setenv("DATABASE_HOST", "database:5433")
    environment.setenv("DATABASE_NAME", "kraken")
    environment.setenv("DATABASE_COMMAND_TIMEOUT", "7.5")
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
    assert get_log(caplog)[3:] == [(logging.INFO, "MQTT persistence enabled. Using unique client id: 'kraken-logger'.")]


@pytest.mark.parametrize("name", ["MQTT_HOST", "DATABASE_HOST", "DATABASE_USER", "DATABASE_PASSWORD"])
def test_run_without_required_setting(name, environment, caplog):
    """
    Test that the logger reports a required setting, that is missing, and does not start. It returns a non-zero exit
    status, so that a supervisor does not take this for a clean shutdown.
    """
    environment.delenv(name)
    workers = Workers(environment)

    assert asyncio.run(main()) == 1

    assert not workers.producers
    assert not workers.consumers
    assert len(caplog.records) == 4
    assert caplog.records[3].levelno == logging.ERROR
    assert caplog.records[3].getMessage().startswith(f"Environment variable undefined: {name} not found.")


INVALID_HOST = "is not a valid hostname or hostname:port. It is not shown, because it might contain a password."
MQTT_CREDENTIALS = "Credentials belong in MQTT_CLIENT_USER and MQTT_CLIENT_PASSWORD."
DATABASE_CREDENTIALS = "Credentials belong in DATABASE_USER and DATABASE_PASSWORD."


@pytest.mark.parametrize(
    ["name", "value", "reason"],
    [
        ["MQTT_HOST", "", "The host is empty."],
        ["MQTT_HOST", "broker1,", "Host 2 of the list is empty."],
        ["MQTT_HOST", "my_broker", f"The host {INVALID_HOST} {MQTT_CREDENTIALS}"],
        ["MQTT_HOST", "broker1, -broker2,broker3", f"Host 2 of the list {INVALID_HOST} {MQTT_CREDENTIALS}"],
        ["MQTT_HOST", ":1883", f"The host {INVALID_HOST} {MQTT_CREDENTIALS}"],
        ["MQTT_HOST", "broker1,bro^ker2", f"Host 2 of the list {INVALID_HOST} {MQTT_CREDENTIALS}"],
        ["MQTT_HOST", "broker:65536", f"The host {INVALID_HOST} {MQTT_CREDENTIALS}"],
        ["MQTT_HOST", "broker1:1883,broker2:99999", f"Host 2 of the list {INVALID_HOST} {MQTT_CREDENTIALS}"],
        ["DATABASE_HOST", "", "The host is empty."],
        ["DATABASE_HOST", "data_base", f"The host {INVALID_HOST} {DATABASE_CREDENTIALS}"],
        ["DATABASE_HOST", "database:99999", f"The host {INVALID_HOST} {DATABASE_CREDENTIALS}"],
        ["DATABASE_HOST", "database:", f"The host {INVALID_HOST} {DATABASE_CREDENTIALS}"],
        ["DATABASE_HOST", "database1,database2", f"The host {INVALID_HOST} {DATABASE_CREDENTIALS}"],
        ["DATABASE_COMMAND_TIMEOUT", "", "Input should be a valid number, unable to parse string as a number"],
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
    assert get_log(caplog)[3:] == [(logging.ERROR, f"Environment variable invalid: {name}: {reason}")]
    assert caplog.records[3].exc_info is None


@pytest.mark.parametrize(
    ["name", "value"],
    [
        ["MQTT_HOST", "kraken:{secret}@broker:1883"],
        ["MQTT_HOST", "mqtt://kraken:{secret}@broker"],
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
    assert [level for level, _ in get_log(caplog)[3:]] == [logging.ERROR]
    assert get_log(caplog)[3][1].startswith(f"Environment variable invalid: {name}: ")
    assert caplog.records[3].exc_info is None
    # A password with a comma is cut in two, when the list of MQTT hosts is split
    for part in [secret, *secret.split(",")]:
        assert part not in caplog.text


@pytest.mark.parametrize(
    ["name", "is_secret"],
    [
        ["MQTT_CLIENT_ID", False],
        ["MQTT_CLIENT_USER", True],
        ["MQTT_CLIENT_PASSWORD", True],
        ["DATABASE_USER", True],
        ["DATABASE_PASSWORD", True],
        ["DATABASE_NAME", False],
    ],
)
def test_run_reports_every_invalid_setting(name, is_secret, environment, caplog):
    """
    Test that every setting, that is validated, is reported by the name of its environment variable, if it is not
    valid. The environment only contains strings, so the value of the setting is replaced by a number here. The value
    must not be logged, because it might be a secret.
    """
    invalid_value = 1234567890

    def fake_setting(setting, *args, **kwargs):
        return invalid_value if setting == name else real_settings[is_secret](setting, *args, **kwargs)

    real_settings = {False: database_logger.config, True: database_logger.load_secret}
    environment.setattr(database_logger, "load_secret" if is_secret else "config", fake_setting)
    workers = Workers(environment)

    assert asyncio.run(main()) == 1

    assert not workers.producers
    assert not workers.consumers
    assert get_log(caplog)[3:] == [
        (logging.ERROR, f"Environment variable invalid: {name}: Input should be a valid string")
    ]
    assert str(invalid_value) not in caplog.text


def test_run_reports_all_invalid_settings(environment, caplog):
    """
    Test that each setting is reported on its own line, if several settings of the same service are not valid.
    """
    environment.setattr(database_logger, "load_secret", lambda *args, **kwargs: 1234567890)
    workers = Workers(environment)

    assert asyncio.run(main()) == 1

    assert not workers.producers
    assert get_log(caplog)[3:] == [
        (logging.ERROR, "Environment variable invalid: MQTT_CLIENT_USER: Input should be a valid string"),
        (logging.ERROR, "Environment variable invalid: MQTT_CLIENT_PASSWORD: Input should be a valid string"),
    ]


def missing_secret_file(path):
    """A secrets file, that does not exist."""
    return f"Cannot read '{path}': No such file or directory."


def secret_directory(path):
    """A directory in place of the secrets file."""
    path.mkdir()
    return f"Cannot read '{path}': Is a directory."


def unreadable_secret_file(path):
    """A secrets file, that the logger is not allowed to read."""
    path.write_text("my secret\n", encoding="utf-8")
    path.chmod(0o000)
    return f"Cannot read '{path}': Permission denied."


def binary_secret_file(path):
    """A secrets file, that is not a text file."""
    path.write_bytes(b"my secret\xff\n")
    return f"'{path}' is not a valid UTF-8 text file."


@pytest.mark.parametrize(
    "name", ["MQTT_CLIENT_USER_FILE", "MQTT_CLIENT_PASSWORD_FILE", "DATABASE_USER_FILE", "DATABASE_PASSWORD_FILE"]
)
@pytest.mark.parametrize(
    "create_secret_file", [missing_secret_file, secret_directory, unreadable_secret_file, binary_secret_file]
)
def test_run_with_unreadable_secret_file(name, create_secret_file, environment, tmp_path, caplog):
    """
    Test that the logger reports a secrets file, that cannot be read, the same way as a setting, that is not valid, and
    does not start. The content of the file must not be logged.
    """
    if create_secret_file is unreadable_secret_file and os.geteuid() == 0:
        pytest.skip("The superuser can read every file.")
    secret_file = tmp_path / "my_secret_file"
    reason = create_secret_file(secret_file)
    environment.setenv(name, str(secret_file))
    workers = Workers(environment)

    assert asyncio.run(main()) == 1

    assert not workers.producers
    assert not workers.consumers
    assert get_log(caplog)[3:] == [(logging.ERROR, f"Environment variable invalid: {name}: {reason}")]
    assert caplog.records[3].exc_info is None
    assert "my secret" not in caplog.text
    assert "0xff" not in caplog.text


class BrokenSecretFile:
    """
    Replaces a secrets file, that can be opened, but fails with the given error as soon as it is read.
    """

    def __init__(self, error: OSError):
        self.__error = error

    def __call__(self, *_args, **_kwargs):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *_exc_info):
        return False

    def read(self):
        """Fail to read the secret."""
        raise self.__error


@pytest.mark.parametrize(
    "name", ["MQTT_CLIENT_USER_FILE", "MQTT_CLIENT_PASSWORD_FILE", "DATABASE_USER_FILE", "DATABASE_PASSWORD_FILE"]
)
@pytest.mark.parametrize(
    ["error", "reason"],
    [
        [OSError(errno.EIO, "Input/output error"), "Input/output error"],
        [OSError(errno.ESTALE, "Stale file handle"), "Stale file handle"],
        [OSError("read failed"), "read failed"],
        [OSError(), "OSError"],
        [TimeoutError(), "TimeoutError"],
    ],
)
def test_run_with_secret_file_failing_to_be_read(name, error, reason, environment, caplog):
    """
    Test that the logger reports the configured path and a reason, if a secrets file can be opened, but reading it
    fails. Such an error does neither know the name of the file nor does it always come with a description.
    """
    secret_file = "/run/secrets/my_secret_file"
    environment.setenv(name, secret_file)
    environment.setattr(database_logger, "open", BrokenSecretFile(error), raising=False)
    workers = Workers(environment)

    assert asyncio.run(main()) == 1

    assert not workers.producers
    assert not workers.consumers
    assert get_log(caplog)[3:] == [
        (logging.ERROR, f"Environment variable invalid: {name}: Cannot read '{secret_file}': {reason}.")
    ]
    assert caplog.records[3].exc_info is None


@pytest.mark.parametrize(
    "name", ["MQTT_CLIENT_USER_FILE", "MQTT_CLIENT_PASSWORD_FILE", "DATABASE_USER_FILE", "DATABASE_PASSWORD_FILE"]
)
@pytest.mark.parametrize("path", ["", "  "])
def test_run_with_empty_secret_file_setting(name, path, environment, caplog):
    """
    Test that the logger reports a setting for a secrets file, that is set, but does not name a file, and does not
    start. The secret is not read from the environment variable in its place.
    """
    environment.setenv(name, path)
    workers = Workers(environment)

    assert asyncio.run(main()) == 1

    assert not workers.producers
    assert not workers.consumers
    assert get_log(caplog)[3:] == [(logging.ERROR, f"Environment variable invalid: {name}: The path is empty.")]


def test_every_validated_setting_has_a_name():
    """
    Test that the logger knows the environment variable of every setting, that is validated.
    """
    assert {model: set(fields) for model, fields in database_logger.SETTING_NAMES.items()} == {
        model.__name__: set(model.model_fields) for model in (MQTTParams, DatabaseParams)
    }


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
    ],
)
def test_entry_point(log_level, result, environment, caplog):
    """
    Test running the logger as a script: It sets up the logging with the log level of the environment and runs the
    logger until it returns, then exits with the status returned by the logger. Here, it returns immediately, because
    the MQTT broker is not configured.
    """
    environment.delenv("MQTT_HOST")
    if log_level is not None:
        environment.setenv("APPLICATION_LOG_LEVEL", log_level)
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
        ("__main__", logging.ERROR)
    ]
    assert caplog.records[3].getMessage().startswith("Environment variable undefined: MQTT_HOST not found.")
