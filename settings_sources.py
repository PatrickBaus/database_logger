"""
Settings from environment variables with pydantic-settings.

This module is self-contained: it only depends on pydantic and pydantic-settings, so it can be copied as it is. Derive
the settings of a program from :class:`EnvSettings`:

    class MqttSettings(EnvSettings):
        model_config = SettingsConfigDict(env_prefix="MQTT_")

        host: str
        client_user: str | None = None
        client_password: SecretStr | None = None

    (mqtt,) = load_settings(MqttSettings)

* A field is read from the environment variable named after the prefix and the field, case-insensitively, e.g.
  ``MQTT_CLIENT_USER``, then from a ``.env`` file in the working directory, then the default is used.
* Secrets can be given in files, following the Docker secrets convention: if ``NAME_FILE`` is set, e.g.
  ``MQTT_CLIENT_PASSWORD_FILE=/run/secrets/mqtt_password``, the value is read from that file, without the line break
  at its end. The file is preferred over ``NAME``. A file, that cannot be read, is ignored with a warning, and
  ``NAME`` or the default is used instead. Files are read every time the settings are loaded, not cached.
* Declare the user and the password of a login as ``Annotated[..., REFUSE_UNREAD_FILE]``. If ``NAME_FILE`` is set, but
  neither the file nor ``NAME`` gives a value, this is an error instead of a missing login.
* An empty value means "not set": ``MQTT_CLIENT_USER=`` gives the default, e.g. None.
* Declare passwords as ``SecretStr``, so that they are never shown, e.g. in a log or a traceback.
* :func:`read_settings` reads one group of settings, typed for the type checker.
* :func:`is_set` tells, whether a setting was given explicitly, e.g. to lock it on a settings page.
* :func:`load_settings` validates several groups of settings at once and reports all errors together, by the names of
  the environment variables, without their values.
"""

import logging
import os
from collections.abc import Mapping
from pathlib import Path
from typing import Any, TypeVar

from pydantic import BeforeValidator, ValidationError
from pydantic.fields import FieldInfo
from pydantic_settings import (
    BaseSettings,
    DotEnvSettingsSource,
    PydanticBaseSettingsSource,
    SettingsConfigDict,
)

__all__ = [
    "REFUSE_UNREAD_FILE",
    "EnvSettings",
    "FileSecretsSource",
    "SettingsError",
    "env_name",
    "is_set",
    "load_settings",
    "read_settings",
]

FILE_SUFFIX = "_FILE"

logger = logging.getLogger(__name__)

SettingsT = TypeVar("SettingsT", bound=BaseSettings)


def env_name(settings_cls: type[BaseSettings], field_name: str) -> str:
    """
    Return the name of the environment variable of a field: its alias, if it has a string alias, otherwise the prefix
    of the settings and the name of the field, in upper case.

    Parameters
    ----------
    settings_cls: type of BaseSettings
        The settings
    field_name: str
        The name of the field

    Returns
    -------
    str
        The name of the environment variable, e.g. "MQTT_CLIENT_USER"
    """
    field = settings_cls.model_fields[field_name]
    if isinstance(field.validation_alias, str):
        return field.validation_alias.upper()
    return f"{settings_cls.model_config.get('env_prefix', '')}{field_name}".upper()


class _UnreadFile:  # pylint: disable=too-few-public-methods
    """Takes the place of the value of a setting, whose secret file gives none. `reason` tells why."""

    def __init__(self, reason: str) -> None:
        self.reason = reason


def _refuse_unread_file(value: Any) -> Any:
    """Raise an error, if the secret file of the setting gives no value."""
    if isinstance(value, _UnreadFile):
        raise ValueError(value.reason)
    return value


# Marks a setting, that must have a value, if its secret file is set
REFUSE_UNREAD_FILE = BeforeValidator(_refuse_unread_file)


class FileSecretsSource(PydanticBaseSettingsSource):
    """
    Read the settings, whose environment variable ``NAME`` has a companion ``NAME_FILE``, from the file it names (the
    Docker secrets convention). ``NAME_FILE`` is looked up in the environment and in the ``.env`` file.

    Parameters
    ----------
    settings_cls: type of BaseSettings
        The settings
    dotenv: DotEnvSettingsSource or None
        The source of the ``.env`` file, to look up ``NAME_FILE`` in it as well
    """

    # The files, that could not be read, as (variable, path, reason), so that each is only reported once
    _reported: set[tuple[str, str, str]] = set()

    def __init__(self, settings_cls: type[BaseSettings], dotenv: DotEnvSettingsSource | None = None) -> None:
        super().__init__(settings_cls)
        self.__dotenv = dotenv
        self.__environment: Mapping[str, str] | None = None

    def __current_environment(self) -> Mapping[str, str]:
        """Return the environment, with the names in upper case unless the settings are case-sensitive."""
        if self.__environment is not None:
            return self.__environment
        if self.config.get("case_sensitive", False):
            return os.environ
        return {key.upper(): value for key, value in os.environ.items()}

    def __variable(self, variable: str) -> str | None:
        """Return the value of a variable, from the environment or else from the .env file."""
        case_sensitive = self.config.get("case_sensitive", False)
        environment = self.__current_environment()
        if variable in environment:
            return environment[variable]
        dotenv = {} if self.__dotenv is None else self.__dotenv.env_vars
        return dotenv.get(variable if case_sensitive else variable.lower())

    def get_field_value(self, field: FieldInfo, field_name: str) -> tuple[Any, str, bool]:
        """
        Return the value of a field read from its secret file.

        Returns
        -------
        tuple
            The value (None if the file gives none), the name of the field and False (the value is not complex)
        """
        name = env_name(self.settings_cls, field_name)
        path = self.__variable(f"{name}{FILE_SUFFIX}")
        if not path:
            return None, field_name, False
        # The file is the only source of a setting, that must have a value
        is_needed = REFUSE_UNREAD_FILE in field.metadata and not self.__variable(name)
        try:
            value = Path(path).read_text(encoding="utf-8")
        except (OSError, UnicodeDecodeError) as exc:
            reason = exc.strerror if isinstance(exc, OSError) and exc.strerror else type(exc).__name__
            if is_needed:
                return _UnreadFile(f"{name}{FILE_SUFFIX} is set, but cannot read {path} ({reason})"), field_name, False
            if (name, path, reason) not in self._reported:
                logger.warning(
                    "Ignoring %s%s: cannot read %s (%s). Using %s instead, if set.",
                    name,
                    FILE_SUFFIX,
                    path,
                    reason,
                    name,
                )
                self._reported.add((name, path, reason))
            return None, field_name, False
        # A file written with `echo secret > file` ends with a line break. An empty file means "not set".
        value = value.rstrip("\r\n")
        if not value and is_needed:
            return _UnreadFile(f"{name}{FILE_SUFFIX} is set, but {path} is empty"), field_name, False
        return value or None, field_name, False

    def __call__(self) -> dict[str, Any]:
        # The environment is read once for all fields, and again, when the settings are loaded the next time
        self.__environment = self.__current_environment()
        try:
            values: dict[str, Any] = {}
            for field_name, field in self.settings_cls.model_fields.items():
                value, key, _ = self.get_field_value(field, field_name)
                if value is not None:
                    values[key] = value
            return values
        finally:
            self.__environment = None


class EnvSettings(BaseSettings):
    """
    The base of the settings read from environment variables, secret files (``NAME_FILE``) and a ``.env`` file. See the
    docstring of the module.
    """

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        env_ignore_empty=True,  # An empty value means "not set"
        extra="ignore",  # The environment and the .env file contain other variables as well
        case_sensitive=False,
    )

    @classmethod
    def settings_customise_sources(  # pylint: disable=too-many-arguments,too-many-positional-arguments
        cls,
        settings_cls: type[BaseSettings],
        init_settings: PydanticBaseSettingsSource,
        env_settings: PydanticBaseSettingsSource,
        dotenv_settings: PydanticBaseSettingsSource,
        file_secret_settings: PydanticBaseSettingsSource,
    ) -> tuple[PydanticBaseSettingsSource, ...]:
        """
        The order of the sources, the first one wins: the arguments of the constructor, the secret files (NAME_FILE),
        the environment and the .env file. The secrets directory of pydantic-settings (``secrets_dir``) is not used.
        """
        dotenv = dotenv_settings if isinstance(dotenv_settings, DotEnvSettingsSource) else None
        return init_settings, FileSecretsSource(settings_cls, dotenv), env_settings, dotenv_settings


def read_settings(settings_cls: type[SettingsT]) -> SettingsT:
    """
    Read a group of settings from the environment, the secret files and the .env file.

    Calling the class directly works as well, but a type checker without the mypy plugin of pydantic expects the
    required settings as arguments of the constructor.

    Parameters
    ----------
    settings_cls: type of BaseSettings
        The settings

    Returns
    -------
    BaseSettings
        The settings

    Raises
    ------
    pydantic.ValidationError
        If settings are missing or invalid. Use load_settings() to report the errors by the names of the variables.
    """
    return settings_cls()


def is_set(settings: BaseSettings, field_name: str) -> bool:
    """
    Tell whether a setting was given explicitly, by the environment, a secret file, the .env file or the constructor,
    instead of being left at its default. An empty value is not set.

    Parameters
    ----------
    settings: BaseSettings
        The settings
    field_name: str
        The name of the field

    Returns
    -------
    bool
        True if the setting was given
    """
    return field_name in settings.model_fields_set


class SettingsError(ValueError):
    """
    Raised by :func:`load_settings`, if settings are missing or invalid. The message lists all of them, one per line,
    by the names of their environment variables, without their values, which may be secrets.

    Parameters
    ----------
    errors: list of tuple of str and str
        The name of the environment variable and the error, for each error
    """

    def __init__(self, errors: list[tuple[str, str]]) -> None:
        self.errors = errors
        super().__init__("Invalid settings:\n" + "\n".join(f"  {name}: {message}" for name, message in errors))


def _describe_errors(settings_cls: type[BaseSettings], exc: ValidationError) -> list[tuple[str, str]]:
    """Return the name of the variable and the message of each error of a group of settings, without the values."""
    described = []
    # pydantic reports an error of a field with an alias by the alias
    fields = {name: name for name in settings_cls.model_fields}
    fields.update(
        {
            field.validation_alias: name
            for name, field in settings_cls.model_fields.items()
            if isinstance(field.validation_alias, str)
        }
    )
    for error in exc.errors(include_input=False, include_url=False):
        field = fields.get(str(error["loc"][0])) if error["loc"] else None
        # An error of several fields, e.g. of a model validator, is labelled with the title of the settings
        group = settings_cls.model_config.get("title") or settings_cls.__name__
        name = group if field is None else env_name(settings_cls, field)
        message = error["msg"].removeprefix("Value error, ")
        described.append((name, "not set" if error["type"] == "missing" else message))
    return described


def load_settings(*settings_classes: type[BaseSettings]) -> tuple[Any, ...]:
    """
    Load several groups of settings, and report the errors of all of them together.

    Parameters
    ----------
    *settings_classes: type of BaseSettings
        The groups of settings

    Returns
    -------
    tuple
        The settings, in the order of the classes

    Raises
    ------
    SettingsError
        If settings are missing or invalid
    """
    errors: list[tuple[str, str]] = []

    def load(settings_cls: type[BaseSettings]) -> BaseSettings | None:
        """Load a group of settings, or add its errors to the errors of all groups."""
        try:
            return settings_cls()
        except ValidationError as exc:
            errors.extend(_describe_errors(settings_cls, exc))
            return None

    loaded = tuple(load(settings_cls) for settings_cls in settings_classes)
    if errors:
        raise SettingsError(errors)
    return loaded
