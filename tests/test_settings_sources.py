"""Unit tests for the settings read from environment variables, secret files and a .env file."""

from typing import Self

import pytest
from pydantic import Field, SecretStr, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from settings_sources import (
    EnvSettings,
    FileSecretsSource,
    SettingsError,
    env_name,
    is_set,
    load_settings,
    read_settings,
)


class BrokerSettings(EnvSettings):
    """A group of settings with a prefix, an optional login and a password."""

    model_config = SettingsConfigDict(env_prefix="BROKER_")

    host: str
    port: int = 1883
    user: str | None = None
    password: SecretStr | None = None


class GadgetSettings(EnvSettings):
    """A group of settings without a prefix, with an alias and a check of several fields."""

    model_config = SettingsConfigDict(title="GADGET_*")

    gadget_name: str = Field(default="gadget", validation_alias="GADGET_LABEL", max_length=100)
    gadget_size: int = 1
    gadget_limit: int = 10

    @model_validator(mode="after")
    def validate_size(self) -> Self:
        """The size must not exceed the limit."""
        if self.gadget_size > self.gadget_limit:
            raise ValueError("GADGET_SIZE must not exceed GADGET_LIMIT.")
        return self


class UntitledSettings(GadgetSettings):
    """The same check, but without a title."""

    model_config = SettingsConfigDict(title=None)


class CaseSensitiveSettings(EnvSettings):
    """Settings, whose variables must be written exactly."""

    model_config = SettingsConfigDict(env_prefix="BROKER_", case_sensitive=True)

    USER: str | None = None


@pytest.fixture(autouse=True, name="isolated_environment")
def isolated_environment_fixture(monkeypatch, tmp_path):
    """No .env file and no variables of the tests, unless a test sets them. The reported files are forgotten."""
    monkeypatch.chdir(tmp_path)
    for name in ("HOST", "PORT", "USER", "PASSWORD"):
        monkeypatch.delenv(f"BROKER_{name}", raising=False)
        monkeypatch.delenv(f"BROKER_{name}_FILE", raising=False)
    for name in ("GADGET_LABEL", "GADGET_SIZE", "GADGET_LIMIT"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(FileSecretsSource, "_reported", set())
    monkeypatch.setenv("BROKER_HOST", "broker.example")
    return monkeypatch


def test_the_settings_are_read_from_the_environment(isolated_environment):
    """A field is read from the variable named after the prefix and the field, case-insensitively."""
    isolated_environment.setenv("BROKER_PORT", "8883")
    isolated_environment.setenv("broker_user", "kraken")

    settings = read_settings(BrokerSettings)

    assert (settings.host, settings.port, settings.user, settings.password) == ("broker.example", 8883, "kraken", None)


def test_a_secret_file_is_preferred(isolated_environment, tmp_path):
    """A secret file (NAME_FILE) is preferred over NAME. Its line break at the end is dropped."""
    for content in ("from the file\n", "from the file\r\n", "from the file"):
        (tmp_path / "password").write_text(content, encoding="utf-8", newline="")
        isolated_environment.setenv("BROKER_PASSWORD", "from the environment")
        isolated_environment.setenv("BROKER_PASSWORD_FILE", str(tmp_path / "password"))

        settings = read_settings(BrokerSettings)

        assert settings.password is not None and settings.password.get_secret_value() == "from the file", content


def test_a_secret_file_is_read_every_time(isolated_environment, tmp_path):
    """The files are not cached, so that a changed secret is used, when the settings are loaded again."""
    secret = tmp_path / "password"
    secret.write_text("first", encoding="utf-8")
    isolated_environment.setenv("BROKER_PASSWORD_FILE", str(secret))
    first = read_settings(BrokerSettings).password
    secret.write_text("second", encoding="utf-8")
    second = read_settings(BrokerSettings).password

    assert first is not None and second is not None
    assert (first.get_secret_value(), second.get_secret_value()) == ("first", "second")


@pytest.mark.parametrize(
    "make_file,reason",
    [
        (lambda path: None, "No such file or directory"),
        (lambda path: path.mkdir(), "Is a directory"),
        (lambda path: path.write_bytes(b"\xff\xfe"), "UnicodeDecodeError"),
        (lambda path: path.write_text("\n", encoding="utf-8"), None),
    ],
    ids=["missing", "directory", "not utf-8", "empty"],
)
def test_a_secret_file_without_a_value(isolated_environment, tmp_path, caplog, make_file, reason):
    """
    A file, that cannot be read or is empty, is reported once, if NAME is used instead. If NAME is not set, this is an
    error, even if the setting has a default.
    """
    path = tmp_path / "password"
    make_file(path)
    isolated_environment.setenv("BROKER_USER_FILE", str(path))
    isolated_environment.setenv("BROKER_USER", "kraken")
    problem = f"{path} is empty" if reason is None else f"cannot read {path} ({reason})"

    with caplog.at_level("WARNING"):
        first, second = read_settings(BrokerSettings), read_settings(BrokerSettings)

    assert (first.user, second.user) == ("kraken", "kraken")
    assert caplog.messages == [f"Ignoring BROKER_USER_FILE: {problem}. Using BROKER_USER instead."]

    isolated_environment.setenv("BROKER_PORT_FILE", str(path))
    isolated_environment.setenv("BROKER_PASSWORD_FILE", str(path))
    with pytest.raises(SettingsError) as error:
        load_settings(BrokerSettings)

    assert error.value.errors == [
        ("BROKER_PORT", f"BROKER_PORT_FILE is set, but {problem}"),
        ("BROKER_PASSWORD", f"BROKER_PASSWORD_FILE is set, but {problem}"),
    ]


def test_an_empty_value_is_not_set(isolated_environment):
    """An empty value means "not set": the default is used, and is_set() is False."""
    isolated_environment.setenv("BROKER_USER", "")
    isolated_environment.setenv("BROKER_PORT", "")
    isolated_environment.setenv("BROKER_PASSWORD_FILE", "")

    settings = read_settings(BrokerSettings)

    assert (settings.user, settings.port, settings.password) == (None, 1883, None)
    assert not any(is_set(settings, name) for name in ("user", "port", "password"))
    assert is_set(settings, "host")


def test_a_setting_equal_to_its_default_is_set(isolated_environment):
    """A setting given explicitly is set, even with the value of its default, e.g. to lock it on a settings page."""
    isolated_environment.setenv("BROKER_PORT", "1883")

    assert is_set(read_settings(BrokerSettings), "port")


def test_the_settings_are_read_from_a_dotenv_file(tmp_path, isolated_environment):
    """Variables, and the paths of secret files, are also read from a .env file. The environment wins."""
    (tmp_path / "password").write_text("from the file", encoding="utf-8")
    (tmp_path / ".env").write_text(
        f"BROKER_USER=from the dotenv file\nBROKER_PORT=1\nBROKER_PASSWORD_FILE={tmp_path / 'password'}\n",
        encoding="utf-8",
    )
    isolated_environment.setenv("BROKER_PORT", "2")

    settings = read_settings(BrokerSettings)

    assert (settings.user, settings.port) == ("from the dotenv file", 2)
    assert settings.password is not None and settings.password.get_secret_value() == "from the file"


def test_the_variables_of_case_sensitive_settings(isolated_environment, tmp_path):
    """Settings may require the exact names of the variables, also of the secret files."""
    (tmp_path / "user").write_text("from the file", encoding="utf-8")
    isolated_environment.setenv("broker_USER_FILE", str(tmp_path / "user"))
    assert read_settings(CaseSensitiveSettings).USER is None

    isolated_environment.setenv("BROKER_USER_FILE", str(tmp_path / "user"))
    assert read_settings(CaseSensitiveSettings).USER == "from the file"


def test_the_secret_file_source_without_a_dotenv_file(isolated_environment, tmp_path):
    """The source of the secret files can be used on its own, without a .env file."""
    (tmp_path / ".env").write_text(f"BROKER_USER_FILE={tmp_path / 'user'}\n", encoding="utf-8")
    (tmp_path / "user").write_text("from the file", encoding="utf-8")

    assert not FileSecretsSource(BrokerSettings)()
    isolated_environment.setenv("BROKER_USER_FILE", str(tmp_path / "user"))
    assert FileSecretsSource(BrokerSettings)() == {"user": "from the file"}


def test_a_password_is_never_shown(isolated_environment):
    """A SecretStr is masked in the representation of the settings, e.g. in a log or a traceback."""
    isolated_environment.setenv("BROKER_PASSWORD", "hidden-pw")

    settings = read_settings(BrokerSettings)

    assert "hidden-pw" not in repr(settings) and "hidden-pw" not in str(settings)
    assert settings.password is not None and settings.password.get_secret_value() == "hidden-pw"


def test_the_names_of_the_variables():
    """The variable of a field is its alias, or the prefix and the name of the field, in upper case."""
    assert env_name(BrokerSettings, "user") == "BROKER_USER"
    assert env_name(GadgetSettings, "gadget_name") == "GADGET_LABEL"
    assert env_name(GadgetSettings, "gadget_size") == "GADGET_SIZE"


def test_an_alias_is_read(isolated_environment):
    """A field with an alias is read from the variable of the alias."""
    isolated_environment.setenv("GADGET_LABEL", "Bench gadget")

    assert read_settings(GadgetSettings).gadget_name == "Bench gadget"


def test_the_groups_of_settings_are_loaded_together(isolated_environment):
    """All groups are returned in the order of the classes."""
    isolated_environment.setenv("GADGET_SIZE", "3")

    broker, gadget = load_settings(BrokerSettings, GadgetSettings)

    assert isinstance(broker, BrokerSettings) and broker.host == "broker.example"
    assert isinstance(gadget, GadgetSettings) and gadget.gadget_size == 3


def test_all_errors_are_reported_at_once(isolated_environment):
    """
    The errors of all groups are reported together, by the names of the variables, without their values. An error of
    several fields is labelled with the title of the group, or its name.
    """
    isolated_environment.delenv("BROKER_HOST")
    isolated_environment.setenv("BROKER_PORT", "hidden-pw")
    isolated_environment.setenv("GADGET_SIZE", "11")

    with pytest.raises(SettingsError) as error:
        load_settings(BrokerSettings, GadgetSettings, UntitledSettings)

    assert error.value.errors == [
        ("BROKER_HOST", "not set"),
        ("BROKER_PORT", "Input should be a valid integer, unable to parse string as an integer"),
        ("GADGET_*", "GADGET_SIZE must not exceed GADGET_LIMIT."),
        ("UntitledSettings", "GADGET_SIZE must not exceed GADGET_LIMIT."),
    ]
    assert str(error.value).splitlines()[:2] == ["Invalid settings:", "  BROKER_HOST: not set"]
    assert "hidden-pw" not in str(error.value)


def test_an_invalid_value_of_an_alias_is_reported_by_its_variable(isolated_environment):
    """pydantic reports an error of a field with an alias by the alias. It is the name of the variable."""
    isolated_environment.setenv("GADGET_LABEL", "x" * 101)

    with pytest.raises(SettingsError) as error:
        load_settings(GadgetSettings)

    assert error.value.errors == [("GADGET_LABEL", "String should have at most 100 characters")]


def test_plain_settings_of_pydantic_can_be_loaded():
    """load_settings() also takes settings, that are not derived from EnvSettings."""

    class PlainSettings(BaseSettings):  # pylint: disable=too-few-public-methods
        """Settings with the defaults of pydantic-settings"""

        broker_host: str

    (plain,) = load_settings(PlainSettings)

    assert plain.broker_host == "broker.example"
