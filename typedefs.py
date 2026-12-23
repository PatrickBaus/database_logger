"""
Pydantic type definitions for the input validator
"""

import re
import ssl
from typing import NamedTuple

from pydantic import BaseModel, Field, field_validator

# A regular expression to match a hostname with an optional port.
# It adheres to RFC 1035 (https://www.rfc-editor.org/rfc/rfc1035) and matches ports
# between 0-65535.
HOSTNAME_REGEX = (
    r"^((?=.{1,255}$)[0-9A-Za-z](?:(?:[0-9A-Za-z]|-){0,61}[0-9A-Za-z])?(?:\.[0-9A-Za-z](?:(?:["
    r"0-9A-Za-z]|-){0,61}[0-9A-Za-z])?)*\.?)(?:\:([0-9]{1,4}|[1-5][0-9]{4}|6[0-4][0-9]{3}|65[0-4][0-9]{"
    r"2}|655[0-2][0-9]|6553[0-5]))?$"
)

# The optional scheme of an MQTT broker
MQTT_SCHEME_REGEX = re.compile(r"^(mqtts?)://", re.IGNORECASE)
# The default ports of the MQTT brokers
MQTT_PORT = 1883
MQTTS_PORT = 8883

# The default of DATABASE_COMMAND_TIMEOUT in seconds. Writing a batch takes milliseconds, so this only limits the time a
# consumer is stuck, if the database does not answer. It is also the time asyncpg allows for connecting by default.
DEFAULT_DATABASE_COMMAND_TIMEOUT = 60


class Broker(NamedTuple):
    """An MQTT broker. As a string, it is "host:port" or, if the connection is encrypted, "mqtts://host:port"."""

    hostname: str
    port: int
    tls: bool = False

    def __str__(self) -> str:
        return f"{'mqtts://' if self.tls else ''}{self.hostname}:{self.port}"

    def tls_context(self, insecure: bool = False) -> ssl.SSLContext | None:
        """
        Return the TLS settings of the connection, None if it is not encrypted. The certificate of the broker must be
        valid for the hostname and signed by an authority, that the system trusts. The environment variable
        SSL_CERT_FILE replaces the file with the trusted authorities.

        Parameters
        ----------
        insecure: bool, default=False
            For testing only: accept any certificate, so anyone can pose as the broker.
        """
        if not self.tls:
            return None
        context = ssl.create_default_context()
        if insecure:
            context.check_hostname = False  # It must be off, before the check of the certificate can be turned off
            context.verify_mode = ssl.CERT_NONE
        return context


def parse_host(host: str, default_port: int, description: str, credential_settings: str) -> tuple[str, int]:
    """
    Parse a hostname:port string. The error raised for an invalid host ends up in the log, so it must not contain a
    secret, that was put into the host setting by mistake, e.g. as user:password@hostname. An invalid host is therefore
    never quoted, not even in parts.

    Parameters
    ----------
    host: str
        A single hostname:port string.
    default_port: int
        The port used if there is no port or port number 0.
    description: str
        The name of the host used in the error message. It is the first word of a sentence.
    credential_settings: str
        The names of the settings, that are meant for the username and the password.

    Returns
    -------
    tuple of str and int
        The hostname and the port.

    Raises
    ------
    ValueError
        If the host is not a valid hostname with an optional port. The message does not contain a secret.
    """
    match = re.search(HOSTNAME_REGEX, host)
    if match is not None:
        return match.group(1), int(match.group(2)) if match.group(2) and not match.group(2) == "0" else default_port

    if not host:
        raise ValueError(f"{description} is empty.")
    raise ValueError(
        f"{description} is not a valid hostname or hostname:port. It is not shown, because it might contain a"
        f" password. Credentials belong in {credential_settings}."
    )


def parse_mqtt_hosts(value: str) -> list[Broker]:
    """
    Parse the MQTT brokers, a single hostname:port string or a comma separated list of them (MQTT_HOST). A host with the
    scheme mqtts:// is connected with TLS, one with mqtt:// or without a scheme is not.

    Parameters
    ----------
    value: str
        Either a single hostname:port string or a comma separated list of hostname:port strings.

    Returns
    -------
    list of Broker
        The brokers. The port defaults to 1883, with TLS to 8883.

    Raises
    ------
    ValueError
        If a host is not valid. The message names the position of the host in the list, but not the host.
    """
    hosts = value.split(",")
    result = []
    for index, host in enumerate(map(str.strip, hosts), start=1):
        scheme = MQTT_SCHEME_REGEX.match(host)
        tls = scheme is not None and scheme.group(1).lower() == "mqtts"
        hostname, port = parse_host(
            host[scheme.end() :] if scheme is not None else host,
            default_port=MQTTS_PORT if tls else MQTT_PORT,
            # Only report the host, that is wrong, not the whole list
            description="The host" if len(hosts) == 1 else f"Host {index} of the list",
            credential_settings="MQTT_CLIENT_USER and MQTT_CLIENT_PASSWORD",
        )
        result.append(Broker(hostname, port, tls))
    return result


def parse_database_host(value: str) -> tuple[str, int]:
    """
    Parse the database host, a single hostname:port string (DATABASE_HOST).

    Parameters
    ----------
    value: str
        A single hostname:port string.

    Returns
    -------
    tuple of str and int
        The hostname and the port. The port defaults to 5432.

    Raises
    ------
    ValueError
        If the host is not valid. The message does not contain the host.
    """
    return parse_host(
        value,
        default_port=5432,
        description="The host",
        credential_settings="DATABASE_USER and DATABASE_PASSWORD",
    )


class MQTTParams(BaseModel):
    """
    Parameters used to connect to the MQTT broker.

    Parameters
    ----------
    hosts: List of Broker
        The servers of a cluster. If no port or port number 0 is provided, it defaults to 1883, with TLS to 8883.
    identifier: str or None
        An MQTT client id used to uniquely identify a client to persist messages.
    username: str or None
        The username used for authentication. Set to None if no username is required
    password: str or None
        The password used for authentication. Set to None if no username is required
    tls_insecure: bool, default=False
        For testing only: do not check the certificates of the brokers
    """

    hosts: list[Broker]
    identifier: str | None
    username: str | None
    password: str | None
    tls_insecure: bool = False

    @field_validator("hosts", mode="before")
    @classmethod
    def ensure_list_of_hosts(cls, value: str) -> list[Broker]:
        """
        Parse
        Parameters
        ----------
        value: str
            Either a single hostname:port string or a comma separated list of hostname:port strings.

        Returns
        -------
        list of Broker
            The brokers.
        """
        return parse_mqtt_hosts(value)


class DatabaseParams(BaseModel):
    """
    Parameters used to connect to the database.

    Parameters
    ----------
    host: Tuple of str and int
        A tuple host:port. If port number 0 is provided the default value of 5432 is used.
    username: str or None
        The username used for authentication. Set to None if no username is required
    password: str or None
        The password used for authentication. Set to None if no username is required
    database: str
        The database name
    command_timeout: float, default=60
        The time in seconds the database has to answer a query. A query, that takes longer, is cancelled and written
        again using a new connection.
    """

    host: tuple[str, int]
    username: str | None
    password: str | None
    database: str
    command_timeout: float = Field(default=DEFAULT_DATABASE_COMMAND_TIMEOUT, gt=0, allow_inf_nan=False)

    @field_validator("host", mode="before")
    @classmethod
    def ensure_hostname(cls, value: str) -> tuple[str, int]:
        """
        Parse
        Parameters
        ----------
        value: str
            A single hostname:port string.

        Returns
        -------
        list of tuple of str and int
            A list of (hostname, port) tuples.
        """
        return parse_database_host(value)
