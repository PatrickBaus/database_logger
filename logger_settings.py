"""
The settings of the Kraken database logger, read from environment variables, Docker secret files (``NAME_FILE``) and a
``.env`` file, see settings_sources.py.
"""

import logging
from pathlib import Path
from typing import Annotated, Any, Self

from pydantic import Field, SecretStr, field_validator, model_validator
from pydantic_settings import SettingsConfigDict

from settings_sources import REFUSE_UNREAD_FILE, EnvSettings
from typedefs import (
    DEFAULT_DATABASE_COMMAND_TIMEOUT,
    DatabaseParams,
    MQTTParams,
    parse_database_host,
    parse_mqtt_hosts,
)

# The default of DATABASE_NAME
DEFAULT_DATABASE_NAME = "sensors"

# The user and the password of a login. A secret file, that is set, must give a value: otherwise an optional login would
# be missing without an error.
LoginUser = Annotated[str, REFUSE_UNREAD_FILE]
LoginPassword = Annotated[SecretStr, REFUSE_UNREAD_FILE]
OptionalLoginUser = Annotated[str | None, REFUSE_UNREAD_FILE]
OptionalLoginPassword = Annotated[SecretStr | None, REFUSE_UNREAD_FILE]


def _secret(value: SecretStr | None) -> str | None:
    """Return the value of a secret, None if it is not set."""
    return None if value is None else value.get_secret_value()


def _login_parameters(server: "DatabaseServerSettings", user: str, password: SecretStr | None) -> DatabaseParams:
    """Return the parameters of the connection to the database `server` with the login."""
    return DatabaseParams.model_validate(
        {
            "host": server.host,
            "username": user,
            "password": _secret(password),
            "database": server.name,
            "command_timeout": server.command_timeout,
        }
    )


class MqttSettings(EnvSettings):
    """
    The MQTT broker: MQTT_HOST, a comma-separated list of host[:port], the optional login and the optional client id
    MQTT_CLIENT_ID, which enables a persistent session. A login, that is only half set, is refused.
    """

    model_config = SettingsConfigDict(env_prefix="MQTT_", title="MQTT_*")

    host: str
    client_id: str | None = None
    client_user: OptionalLoginUser = None
    client_password: OptionalLoginPassword = None

    @field_validator("host")
    @classmethod
    def validate_hosts(cls, value: str) -> str:
        """Make sure, that the hosts can be parsed. The error does not show them, they might contain a secret."""
        parse_mqtt_hosts(value)
        return value

    @model_validator(mode="after")
    def validate_login(self) -> Self:
        """Make sure, that the user and the password are set together."""
        if (self.client_user is None) != (self.client_password is None):
            missing, given = ("USER", "PASSWORD") if self.client_user is None else ("PASSWORD", "USER")
            raise ValueError(
                f"MQTT_CLIENT_{missing} is not set, but MQTT_CLIENT_{given} is. Set MQTT_CLIENT_{missing} (or"
                f" MQTT_CLIENT_{missing}_FILE) to log in to the broker, or remove MQTT_CLIENT_{given} to connect"
                " without a login."
            )
        return self

    def parameters(self) -> MQTTParams:
        """Return the parameters of the connection to the broker."""
        return MQTTParams.model_validate(
            {
                "hosts": self.host,
                "identifier": self.client_id,
                "username": self.client_user,
                "password": _secret(self.client_password),
            }
        )


class DatabaseServerSettings(EnvSettings):
    """
    The database server, shared by the logger and migrate.py: DATABASE_HOST, a single host[:port], the name of the
    database DATABASE_NAME, sensors by default, and the time the database has to answer a query
    DATABASE_COMMAND_TIMEOUT.
    """

    model_config = SettingsConfigDict(env_prefix="DATABASE_", title="DATABASE_*")

    host: str
    name: str = DEFAULT_DATABASE_NAME
    command_timeout: float = Field(default=float(DEFAULT_DATABASE_COMMAND_TIMEOUT), gt=0, allow_inf_nan=False)

    @field_validator("host")
    @classmethod
    def validate_host(cls, value: str) -> str:
        """Make sure, that the host can be parsed. The error does not contain the host, it might contain a secret."""
        parse_database_host(value)
        return value


class DatabaseSettings(DatabaseServerSettings):
    """
    The database of the logger: the server (see DatabaseServerSettings) and the login of the logger DATABASE_USER and
    DATABASE_PASSWORD.
    """

    user: LoginUser
    password: LoginPassword

    def parameters(self) -> DatabaseParams:
        """Return the parameters of the connection to the database."""
        return DatabaseParams.model_validate(
            {
                "host": self.host,
                "username": self.user,
                "password": self.password.get_secret_value(),
                "database": self.name,
                "command_timeout": self.command_timeout,
            }
        )


class MigrationLoginSettings(EnvSettings):
    """
    The login of migrate.py, that owns the schema of the database: MIGRATION_DATABASE_USER and
    MIGRATION_DATABASE_PASSWORD. migrate.py connects to the server of the logger (see DatabaseServerSettings).
    """

    model_config = SettingsConfigDict(env_prefix="MIGRATION_DATABASE_", title="MIGRATION_DATABASE_*")

    user: LoginUser
    password: LoginPassword

    def parameters(self, server: DatabaseServerSettings) -> DatabaseParams:
        """Return the parameters of the connection to the database `server` with this login."""
        return _login_parameters(server, self.user, self.password)


class StartupMigrationLoginSettings(EnvSettings):
    """
    The login, that the logger applies the migrations with, when it starts: MIGRATION_DATABASE_USER and
    MIGRATION_DATABASE_PASSWORD, like the one of migrate.py. It is optional: without it, the logger skips the
    migrations. A login, that is only half set, is refused.
    """

    model_config = SettingsConfigDict(env_prefix="MIGRATION_DATABASE_", title="MIGRATION_DATABASE_*")

    user: OptionalLoginUser = None
    password: OptionalLoginPassword = None

    @model_validator(mode="after")
    def validate_login(self) -> Self:
        """Make sure, that the user and the password are set together."""
        if (self.user is None) != (self.password is None):
            missing, given = ("USER", "PASSWORD") if self.user is None else ("PASSWORD", "USER")
            raise ValueError(
                f"MIGRATION_DATABASE_{missing} is not set, but MIGRATION_DATABASE_{given} is. Set"
                f" MIGRATION_DATABASE_{missing} (or MIGRATION_DATABASE_{missing}_FILE) to apply the migrations at"
                f" startup, or remove MIGRATION_DATABASE_{given} to skip them."
            )
        return self

    def parameters(self, server: DatabaseServerSettings) -> DatabaseParams | None:
        """Return the parameters of the connection to the database `server` with this login, None if it is not set."""
        return None if self.user is None else _login_parameters(server, self.user, self.password)


class QueueSettings(EnvSettings):
    """
    The queue of the events, that wait to be written to the database: QUEUE_DIRECTORY, the directory, that keeps them,
    if the logger is stopped, while the database is down. By default, they are lost.
    """

    model_config = SettingsConfigDict(env_prefix="QUEUE_", title="QUEUE_*")

    directory: Path | None = None


class LogSettings(EnvSettings):
    """
    The log level: LOG_LEVEL, a name like "INFO" or a number. Anything else is INFO.
    """

    log_level: int = logging.INFO

    @field_validator("log_level", mode="before")
    @classmethod
    def validate_log_level(cls, value: Any) -> int:
        """Parse a name or a number of a log level."""
        return parse_log_level(value)


def parse_log_level(log_level: int | str) -> int:
    """
    Parse an int or string, then return its standard log level definition.
    Parameters
    ----------
    log_level: int or str
        The log level. Either a string or a number.
    Returns
    -------
    int
        The log level as defined by the standard library. Returns logging.INFO as default
    """
    try:
        level = int(log_level)
    except ValueError:
        # parse the string
        level = logging.getLevelName(str(log_level).upper())
    if isinstance(level, int):
        return level
    return logging.INFO  # default log level
