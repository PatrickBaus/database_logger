"""
Tests for the settings of the database logger and the example of the settings, .env.example.
"""

import logging
import re
from pathlib import Path
from typing import Any

import pytest

from logger_settings import (
    DatabaseServerSettings,
    DatabaseSettings,
    LogSettings,
    MigrationLoginSettings,
    MqttSettings,
    QueueSettings,
    StartupMigrationLoginSettings,
    parse_log_level,
)
from settings_sources import FileSecretsSource, SettingsError, env_name, load_settings, read_settings

SAMPLE_DOTENV = Path(__file__).parent.parent / ".env.example"

# The variables of .env.example, that are required: it shows an example, not a default. The values let the settings of
# their group be read, when another variable of the group is checked.
REQUIRED_EXAMPLES = {
    "MQTT_HOST": "broker.example",
    "DATABASE_HOST": "database.example",
    "DATABASE_USER": "example-user",
    "DATABASE_PASSWORD": "example-password",
    "MIGRATION_DATABASE_USER": "example-owner",
    "MIGRATION_DATABASE_PASSWORD": "example-owner-password",
}


@pytest.fixture(name="environment")
def fixture_environment(monkeypatch, tmp_path) -> pytest.MonkeyPatch:
    """No .env file and no settings of the logger in the environment. The reported secret files are forgotten."""
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(FileSecretsSource, "_reported", set())
    for name in setting_fields():
        monkeypatch.delenv(name, raising=False)
        monkeypatch.delenv(f"{name}_FILE", raising=False)
    return monkeypatch


def setting_fields() -> dict[str, tuple[Any, str]]:
    """Return the settings of the logger and migrate.py by the names of their variables, as their class and field."""
    return {
        env_name(settings_cls, field): (settings_cls, field)
        for settings_cls in (MqttSettings, DatabaseSettings, QueueSettings, LogSettings, MigrationLoginSettings)
        # pylint cannot infer the fields of a pydantic model
        for field in settings_cls.model_fields  # pylint: disable=not-an-iterable
    }


def test_the_names_of_the_variables():
    """The settings are read from the variables, that the logger has always used."""
    assert set(setting_fields()) == {
        "LOG_LEVEL",
        "DATABASE_COMMAND_TIMEOUT",
        "DATABASE_HOST",
        "DATABASE_NAME",
        "DATABASE_PASSWORD",
        "DATABASE_USER",
        "MQTT_CLIENT_ID",
        "MQTT_CLIENT_PASSWORD",
        "MQTT_CLIENT_USER",
        "MQTT_HOST",
        "QUEUE_DIRECTORY",
        "MIGRATION_DATABASE_USER",
        "MIGRATION_DATABASE_PASSWORD",
    }


@pytest.mark.skipif(not SAMPLE_DOTENV.exists(), reason=".env.example is not part of the Docker image")
def test_the_example_lists_all_settings():
    """.env.example lists every setting of the logger and migrate.py, and only those."""
    example = SAMPLE_DOTENV.read_text(encoding="utf-8")
    listed = {match.group(1) for match in re.finditer(r"^#?([A-Z][A-Z0-9_]*)=", example, re.MULTILINE)}
    assert listed == set(setting_fields())


@pytest.mark.skipif(not SAMPLE_DOTENV.exists(), reason=".env.example is not part of the Docker image")
def test_the_example_shows_the_defaults(environment):
    """
    The values, that .env.example shows, are the defaults: read through the settings, they give the default values. A
    required variable has no default.
    """
    shown = dict(re.findall(r"^#([A-Z][A-Z0-9_]*)=(.*)$", SAMPLE_DOTENV.read_text(encoding="utf-8"), re.MULTILINE))
    fields = setting_fields()
    for name, value in shown.items():
        settings_cls, field = fields[name]
        if name in REQUIRED_EXAMPLES:
            assert settings_cls.model_fields[field].is_required(), f"{name} has a default"
            continue
        for required, example in REQUIRED_EXAMPLES.items():
            environment.setenv(required, example)
        environment.setenv(name, value)
        default = settings_cls.model_fields[field].get_default(call_default_factory=True)
        assert str(getattr(read_settings(settings_cls), field)) == str(default), f"{name}={value}"
        environment.delenv(name)
    assert set(REQUIRED_EXAMPLES) <= set(shown)


def test_the_passwords_are_never_shown(environment):
    """The passwords are masked in the representation of the settings, e.g. in a log or a traceback."""
    for required, example in REQUIRED_EXAMPLES.items():
        environment.setenv(required, example)
    environment.setenv("MQTT_CLIENT_USER", "example-mqtt-user")
    environment.setenv("MQTT_CLIENT_PASSWORD", "hidden-pw")

    settings = [read_settings(MqttSettings), read_settings(DatabaseSettings)]

    assert "hidden-pw" not in repr(settings) and "example-password" not in repr(settings)
    assert settings[0].parameters().password == "hidden-pw"
    assert settings[1].parameters().password == "example-password"


@pytest.mark.parametrize(
    ["log_level", "result"],
    [
        [None, logging.INFO],
        ["", logging.INFO],
        ["DEBUG", logging.DEBUG],
        ["debug", logging.DEBUG],
        ["Warning", logging.WARNING],
        ["CRITICAL", logging.CRITICAL],
        ["10", logging.DEBUG],
        ["foo", logging.INFO],
    ],
)
def test_the_log_level(log_level, result, environment):
    """
    LOG_LEVEL is a name or a number of a log level. Unknown log levels and an empty value give INFO.
    """
    if log_level is not None:
        environment.setenv("LOG_LEVEL", log_level)

    assert read_settings(LogSettings).log_level == result


@pytest.mark.parametrize(
    ["log_level", "result"],
    [
        ["DEBUG", logging.DEBUG],
        ["debug", logging.DEBUG],
        ["Warning", logging.WARNING],
        ["CRITICAL", logging.CRITICAL],
        [logging.ERROR, logging.ERROR],
        ["10", logging.DEBUG],
        ["foo", logging.INFO],
        ["", logging.INFO],
    ],
)
def test_parse_log_level(log_level, result):
    """
    Test parsing the log level from a number or a string. Unknown log levels default to INFO.
    """
    assert parse_log_level(log_level) == result


def test_the_settings_of_migrate_py(environment):
    """
    migrate.py connects to the server of the logger with its own login, which is never shown. The login of the logger
    is not needed.
    """
    environment.setenv("DATABASE_HOST", "database.example:5433")
    environment.setenv("DATABASE_NAME", "example_sensors")
    environment.setenv("MIGRATION_DATABASE_USER", "example-owner")
    environment.setenv("MIGRATION_DATABASE_PASSWORD", "hidden-pw")

    login = read_settings(MigrationLoginSettings)
    parameters = login.parameters(read_settings(DatabaseServerSettings))

    assert "hidden-pw" not in repr(login)
    assert parameters.model_dump() == {
        "host": ("database.example", 5433),
        "username": "example-owner",
        "password": "hidden-pw",
        "database": "example_sensors",
        "command_timeout": 60,
    }


@pytest.mark.parametrize(["given", "missing"], [["USER", "PASSWORD"], ["PASSWORD", "USER"]])
def test_half_an_mqtt_login(given, missing, environment):
    """A login of the broker, that is only half set, is a mistake. The message names the missing part."""
    environment.setenv("MQTT_HOST", "broker.example")
    environment.setenv(f"MQTT_CLIENT_{given}", "hidden-value")

    with pytest.raises(SettingsError) as error:
        load_settings(MqttSettings)

    assert str(error.value) == (
        f"Invalid settings:\n  MQTT_*: MQTT_CLIENT_{missing} is not set, but MQTT_CLIENT_{given} is. Set"
        f" MQTT_CLIENT_{missing} (or MQTT_CLIENT_{missing}_FILE) to log in to the broker, or remove MQTT_CLIENT_{given}"
        " to connect without a login."
    )
    assert "hidden-value" not in str(error.value)


@pytest.mark.parametrize("content", [None, "\n"], ids=["missing", "empty"])
@pytest.mark.parametrize(
    ["settings_cls", "names"],
    [
        [MqttSettings, ["MQTT_CLIENT_USER", "MQTT_CLIENT_PASSWORD"]],
        [DatabaseSettings, ["DATABASE_USER", "DATABASE_PASSWORD"]],
        [MigrationLoginSettings, ["MIGRATION_DATABASE_USER", "MIGRATION_DATABASE_PASSWORD"]],
        [StartupMigrationLoginSettings, ["MIGRATION_DATABASE_USER", "MIGRATION_DATABASE_PASSWORD"]],
    ],
)
def test_a_login_from_files_without_a_value(settings_cls, names, content, environment, tmp_path):
    """If the files of a login are set, but give no value, this is an error, even if the login is optional."""
    environment.setenv("MQTT_HOST", "broker.example")
    environment.setenv("DATABASE_HOST", "database.example")
    if content is not None:
        (tmp_path / "secret").write_text(content, encoding="utf-8")
    for name in names:
        environment.setenv(f"{name}_FILE", str(tmp_path / "secret"))

    with pytest.raises(SettingsError) as error:
        load_settings(settings_cls)

    assert [name for name, _ in error.value.errors] == names


def test_the_broker_without_a_login(environment):
    """Without a login, the logger connects to the broker without authentication."""
    environment.setenv("MQTT_HOST", "broker.example")

    parameters = read_settings(MqttSettings).parameters()

    assert parameters.username is None and parameters.password is None
