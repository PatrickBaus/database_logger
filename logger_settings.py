"""
The settings of the Kraken database logger, read from environment variables, Docker secret files (``NAME_FILE``) and a
``.env`` file, see settings_sources.py.
"""

import logging
from typing import Any

from pydantic import Field, SecretStr, field_validator
from pydantic_settings import SettingsConfigDict

from settings_sources import EnvSettings
from typedefs import (
    DEFAULT_DATABASE_COMMAND_TIMEOUT,
    DatabaseParams,
    MQTTParams,
    parse_database_host,
    parse_mqtt_hosts,
)

# The default of DATABASE_NAME
DEFAULT_DATABASE_NAME = "sensors"


def _secret(value: SecretStr | None) -> str | None:
    """Return the value of a secret, None if it is not set."""
    return None if value is None else value.get_secret_value()


class MqttSettings(EnvSettings):
    """
    The MQTT broker: MQTT_HOST, a comma-separated list of host[:port], the optional login and the optional client id
    MQTT_CLIENT_ID, which enables a persistent session.
    """

    model_config = SettingsConfigDict(env_prefix="MQTT_", title="MQTT_*")

    host: str
    client_id: str | None = None
    client_user: str | None = None
    client_password: SecretStr | None = None

    @field_validator("host")
    @classmethod
    def validate_hosts(cls, value: str) -> str:
        """Make sure, that the hosts can be parsed. The error does not show them, they might contain a secret."""
        parse_mqtt_hosts(value)
        return value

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


class DatabaseSettings(EnvSettings):
    """
    The database: DATABASE_HOST, a single host[:port], the login DATABASE_USER and DATABASE_PASSWORD, the name of the
    database DATABASE_NAME, sensors by default, and the time the database has to answer a query
    DATABASE_COMMAND_TIMEOUT.
    """

    model_config = SettingsConfigDict(env_prefix="DATABASE_", title="DATABASE_*")

    host: str
    user: str
    password: SecretStr
    name: str = DEFAULT_DATABASE_NAME
    command_timeout: float = Field(default=float(DEFAULT_DATABASE_COMMAND_TIMEOUT), gt=0, allow_inf_nan=False)

    @field_validator("host")
    @classmethod
    def validate_host(cls, value: str) -> str:
        """Make sure, that the host can be parsed. The error does not contain the host, it might contain a secret."""
        parse_database_host(value)
        return value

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


class LogSettings(EnvSettings):
    """
    The log level: APPLICATION_LOG_LEVEL, a name like "INFO" or a number. Anything else is INFO.
    """

    model_config = SettingsConfigDict(env_prefix="APPLICATION_", title="APPLICATION_*")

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
