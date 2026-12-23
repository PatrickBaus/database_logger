"""
Tests for the MQTT producer, that reads the events from the MQTT broker.
"""

import asyncio
import logging
import socket
import ssl
from dataclasses import dataclass
from decimal import Decimal

import aiomqtt
import pytest
from paho.mqtt.enums import MQTTErrorCode
from paho.mqtt.packettypes import PacketTypes
from paho.mqtt.reasoncodes import ReasonCode

import database_logger
from database_logger import DatabaseLogger
from tests.helpers import TEST_TIMEOUT, run_until
from typedefs import MQTTParams

SENSOR_UUID = "a9d2a6b5-5b0c-4b5e-9d3c-0b7a7c1c2d3e"


@dataclass
class Session:
    """
    The script of one connection attempt to the fake MQTT broker. If there is no error and the connection is not kept
    open, the stream of messages ends after the last message.
    """

    connect_error: Exception | None = None  # Raised when connecting
    subscribe_error: Exception | None = None  # Raised when subscribing
    # The answer of the broker to the subscription or None for an answer without a reason code. RabbitMQ never grants
    # QoS 2.
    suback: str | None = "Granted QoS 1"
    payloads: tuple = ()  # The payload of the messages delivered
    error: Exception | None = None  # Raised after the last message
    keep_open: bool = False  # Wait forever after the last message
    unread: tuple = ()  # The payload of the messages received, but not read, when the connection is closed


def create_message(payload) -> aiomqtt.Message:
    """Create a message of a sensor."""
    return aiomqtt.Message(
        topic=f"sensors/room/temperature/{SENSOR_UUID}", payload=payload, qos=2, retain=False, mid=1, properties=None
    )


class FakeClient:
    """
    A stand-in for `MqttClient`, that plays the script of a session.
    """

    def __init__(self, broker: "FakeBroker", session: Session | None, **kwargs):
        self.__broker = broker
        self.__session = session
        self.kwargs = kwargs
        self.subscriptions: list[tuple[str, int]] = []
        self.connected = False
        self.was_connected = False

    async def __aenter__(self):
        if self.__session is not None and self.__session.connect_error is not None:
            raise self.__session.connect_error
        self.connected = self.was_connected = True
        return self

    async def __aexit__(self, exc_type, exc, traceback):
        self.connected = False

    def take_messages(self) -> list[aiomqtt.Message]:
        """The messages, that were received, but not read."""
        return [create_message(payload) for payload in self.__session.unread] if self.__session is not None else []

    async def subscribe(self, topic: str, qos: int) -> list[ReasonCode]:
        """
        Record the subscription or raise the error of the script. Like `aiomqtt.Client.subscribe()`, return the reason
        codes of the SUBACK packet, one per topic. With the callback API of paho-mqtt used by aiomqtt, these are
        `ReasonCode` objects for all versions of the MQTT protocol. A rejected subscription is returned, not raised.
        """
        if self.__session is not None and self.__session.subscribe_error is not None:
            raise self.__session.subscribe_error
        self.subscriptions.append((topic, qos))
        suback = Session.suback if self.__session is None else self.__session.suback
        return [] if suback is None else [ReasonCode(PacketTypes.SUBACK, suback)]

    @property
    async def messages(self):
        """The messages of the script. If the broker has run out of scripts, wait for messages forever."""
        if self.__session is None:
            self.__broker.exhausted.set()
            await asyncio.Event().wait()
            return
        for payload in self.__session.payloads:
            yield create_message(payload)
        if self.__session.error is not None:
            raise self.__session.error
        if self.__session.keep_open:
            await asyncio.Event().wait()


class FakeBroker:  # pylint: disable=too-few-public-methods
    """
    A stand-in for the MQTT broker. Each connection attempt plays the next session. When there are no more sessions, the
    client connects and then waits for messages forever.
    """

    def __init__(self, *sessions: Session):
        self.__sessions = list(sessions)
        self.clients: list[FakeClient] = []
        self.exhausted = asyncio.Event()

    def connect(self, **kwargs) -> FakeClient:
        """Replaces `MqttClient()`."""
        client = FakeClient(self, self.__sessions.pop(0) if self.__sessions else None, **kwargs)
        self.clients.append(client)
        return client


def socket_error(error: OSError) -> aiomqtt.MqttError:
    """
    Create the exception, that `aiomqtt.Client` raises, if the socket cannot be opened. aiomqtt replaces the `OSError`
    with an `MqttError`, that has the message of the `OSError` and the `OSError` as its (suppressed) context.
    """
    with pytest.raises(aiomqtt.MqttError) as exc_info:
        try:
            raise error
        except OSError as exc:
            raise aiomqtt.MqttError(str(exc)) from None
    return exc_info.value


def timeout_error() -> aiomqtt.MqttError:
    """
    Create the exception, that `aiomqtt.Client` raises, if the broker does not answer in time. aiomqtt replaces the
    `TimeoutError` of asyncio with an `MqttError`, that has the `TimeoutError` as its (suppressed) context.
    """
    with pytest.raises(aiomqtt.MqttError) as exc_info:
        try:
            raise TimeoutError
        except TimeoutError:
            raise aiomqtt.MqttError("Operation timed out") from None
    return exc_info.value


def connect_error(reason: str) -> aiomqtt.MqttError:
    """
    Create the exception, that `aiomqtt.Client` raises, if the broker rejects the connection. With the callback API of
    paho-mqtt used by aiomqtt, the reason is a `ReasonCode` for all versions of the MQTT protocol.
    """
    return aiomqtt.exceptions.MqttConnectError(ReasonCode(PacketTypes.CONNACK, reason))


def disconnect_error(reason: str = "Unspecified error") -> aiomqtt.MqttError:
    """
    Create the exception, that `aiomqtt.Client.messages` raises, if the connection is lost while waiting for a message.
    aiomqtt raises an `MqttError` from the `MqttCodeError` created, when paho-mqtt reports the disconnect. With the
    callback API of paho-mqtt used by aiomqtt, its reason is a `ReasonCode` for all versions of the MQTT protocol. A
    connection closed or reset is an "Unspecified error" (128), paho-mqtt does not tell why the connection is gone.
    """
    return disconnect_code_error(ReasonCode(PacketTypes.DISCONNECT, reason))


def disconnect_code_error(reason: ReasonCode | int | None) -> aiomqtt.MqttError:
    """
    Create the exception raised by `aiomqtt.Client.messages` for a lost connection with any code accepted by aiomqtt.
    """
    with pytest.raises(aiomqtt.MqttError) as exc_info:
        raise aiomqtt.MqttError("Disconnected during message iteration") from aiomqtt.MqttCodeError(
            reason, "Unexpected disconnection"
        )
    return exc_info.value


def subscribe_error(code: ReasonCode | int | None) -> aiomqtt.MqttError:
    """
    Create the exception, that `aiomqtt.Client.subscribe()` raises, if paho-mqtt cannot send the request. paho-mqtt
    returns an `MQTTErrorCode` (int), which is `MQTT_ERR_NO_CONN` (4), if the connection is gone. aiomqtt accepts any
    code. A subscription rejected by the broker is not an error, its reason code is returned by `subscribe()`.
    """
    return aiomqtt.MqttCodeError(code, "Could not subscribe to topic")


def create_config(hosts: str = "broker", identifier: str | None = None) -> MQTTParams:
    """Create the MQTT configuration like `DatabaseLogger.run()` does."""
    return MQTTParams.model_validate(
        {"hosts": hosts, "identifier": identifier, "username": "user", "password": "secret"}
    )


def run_producer(monkeypatch, broker: FakeBroker, mqtt_config: MQTTParams | None = None, **kwargs) -> list:
    """
    Run the producer until it has played all sessions of the broker, then cancel it.

    Returns
    -------
    list
        The events put into the queue by the producer.
    """
    monkeypatch.setattr(database_logger, "MqttClient", broker.connect)

    async def scenario() -> list:
        queue: asyncio.Queue = asyncio.Queue()
        # Reconnect without delay by default to keep the tests fast
        producer = DatabaseLogger().mqtt_producer(
            mqtt_config or create_config(), queue, **{"reconnect_interval": 0} | kwargs
        )
        await run_until(producer, broker.exhausted.wait())
        return [queue.get_nowait() for _ in range(queue.qsize())]

    return asyncio.run(scenario())


def get_log(caplog) -> list[tuple[int, str]]:
    """Get the log level and the message of everything logged by the logger."""
    return [(record.levelno, record.getMessage()) for record in caplog.records if record.name == "database_logger"]


VALID_PAYLOAD = b'{"timestamp": 1700000000.5, "uuid": "%s", "sid": 0, "value": 21.5}' % SENSOR_UUID.encode()


def test_producer_forwards_events(monkeypatch, caplog):
    """
    Test that the producer subscribes to the sensor topics and puts the decoded events into the queue.
    """
    broker = FakeBroker(Session(payloads=(VALID_PAYLOAD, '{"value": 3}')))

    with caplog.at_level(logging.DEBUG):
        events = run_producer(monkeypatch, broker)

    assert events == [
        {"timestamp": Decimal("1700000000.5"), "uuid": SENSOR_UUID, "sid": 0, "value": Decimal("21.5")},
        {"value": 3},
    ]
    # Floats must be decoded as Decimal, because the database stores the values as numeric
    assert isinstance(events[0]["timestamp"], Decimal)
    assert isinstance(events[0]["value"], Decimal)
    assert broker.clients[0].subscriptions == [("sensors/#", 2)]
    assert get_log(caplog)[:5] == [
        (logging.INFO, "Connecting producer to MQTT broker at 'broker:1883'."),
        (logging.INFO, "Successfully connected producer to MQTT broker at 'broker:1883'."),
        (logging.DEBUG, "Subscribed to 'sensors/#': Granted QoS 1."),
        (logging.DEBUG, f"MQTT message received: ({VALID_PAYLOAD!r})."),
        (logging.DEBUG, 'MQTT message received: ({"value": 3}).'),
    ]


@pytest.mark.parametrize("payload", [b"not json", b"", b'{"value": ', None, 21.5])
def test_producer_drops_invalid_messages(payload, monkeypatch, caplog):
    """
    Test that a message, that is not JSON, is logged and dropped without affecting the other messages.
    """
    broker = FakeBroker(Session(payloads=(payload, VALID_PAYLOAD)))

    events = run_producer(monkeypatch, broker)

    assert [event["uuid"] for event in events] == [SENSOR_UUID]
    assert get_log(caplog) == [
        (
            logging.WARNING,
            f"Received invalid message '{payload}' on channel 'sensors/room/temperature/{SENSOR_UUID}'.",
        )
    ]


@pytest.mark.parametrize(
    ["identifier", "clean_session"],
    [
        ["kraken-logger", False],  # The broker keeps the session, and the messages sent while the logger is offline
        [None, True],
        ["", True],
    ],
)
def test_producer_connection_parameters(identifier, clean_session, monkeypatch):
    """
    Test that the configuration is passed on to the MQTT client and that the session is persistent, if there is a
    client id.
    """
    broker = FakeBroker()

    run_producer(monkeypatch, broker, create_config("broker:1884", identifier))

    assert [client.kwargs for client in broker.clients] == [
        {
            "hostname": "broker",
            "port": 1884,
            "tls_context": None,
            "identifier": identifier,
            "username": "user",
            "password": "secret",
            "clean_session": clean_session,
        }
    ]


def test_producer_encrypts_the_connection(monkeypatch, caplog):
    """
    Test that the certificate of the broker and its hostname are checked, if the scheme of the broker is mqtts://.
    """
    broker = FakeBroker()

    with caplog.at_level(logging.INFO):
        run_producer(monkeypatch, broker, create_config("mqtts://broker"))

    client = broker.clients[0]
    context = client.kwargs["tls_context"]
    assert (client.kwargs["hostname"], client.kwargs["port"]) == ("broker", 8883)
    assert (context.verify_mode, context.check_hostname) == (ssl.CERT_REQUIRED, True)
    assert get_log(caplog)[0] == (logging.INFO, "Connecting producer to MQTT broker at 'mqtts://broker:8883'.")


def test_producer_accepts_any_certificate_if_told_to(monkeypatch):
    """
    Test that neither the certificate of the broker nor its hostname are checked with the switch for testing.
    """
    broker = FakeBroker()

    run_producer(
        monkeypatch,
        broker,
        MQTTParams(hosts="mqtts://broker", identifier=None, username=None, password=None, tls_insecure=True),
    )

    context = broker.clients[0].kwargs["tls_context"]
    assert (context.verify_mode, context.check_hostname) == (ssl.CERT_NONE, False)
    assert "tls_insecure" not in broker.clients[0].kwargs


def test_producer_cycles_through_hosts(monkeypatch, caplog, sleep_delays):
    """
    Test that the producer tries the next broker of the cluster, if it cannot connect or the connection is lost.
    """
    broker = FakeBroker(
        Session(connect_error=socket_error(ConnectionRefusedError(111, "Connection refused"))),
        Session(payloads=(VALID_PAYLOAD,), error=disconnect_error()),
        Session(connect_error=socket_error(ConnectionRefusedError(111, "Connection refused"))),
    )

    with caplog.at_level(logging.INFO):
        events = run_producer(monkeypatch, broker, create_config("broker1,broker2:1884"), reconnect_interval=3)

    assert len(events) == 1
    assert [(client.kwargs["hostname"], client.kwargs["port"]) for client in broker.clients] == [
        ("broker1", 1883),
        ("broker2", 1884),
        ("broker1", 1883),
        ("broker2", 1884),
    ]
    # The first connection attempt is made immediately, the others after the reconnect interval
    assert sleep_delays[0] == 0
    assert sleep_delays[1:] == pytest.approx([3, 3, 3], abs=0.5)
    assert get_log(caplog) == [
        (logging.INFO, "Connecting producer to MQTT broker at 'broker1:1883'."),
        (logging.WARNING, "Connection refused by MQTT server (broker1:1883). Retrying."),
        (logging.INFO, "Delaying reconnect by 3 s."),
        (logging.INFO, "Connecting producer to MQTT broker at 'broker2:1884'."),
        (logging.INFO, "Successfully connected producer to MQTT broker at 'broker2:1884'."),
        (logging.ERROR, "Connection to MQTT server (broker2:1884) lost. Reconnecting."),
        (logging.INFO, "Delaying reconnect by 3 s."),
        (logging.INFO, "Connecting producer to MQTT broker at 'broker1:1883'."),
        (logging.WARNING, "Connection refused by MQTT server (broker1:1883). Retrying."),
        (logging.INFO, "Delaying reconnect by 3 s."),
        (logging.INFO, "Connecting producer to MQTT broker at 'broker2:1884'."),
        (logging.INFO, "Successfully connected producer to MQTT broker at 'broker2:1884'."),
    ]


def test_producer_does_not_log_short_delays(monkeypatch, caplog, sleep_delays):
    """
    Test that a delay of less than half a second is not logged, because it would be shown as a delay of 0 s.
    """
    broker = FakeBroker(Session(connect_error=socket_error(ConnectionRefusedError(111, "Connection refused"))))

    with caplog.at_level(logging.INFO):
        run_producer(monkeypatch, broker, reconnect_interval=0.4)

    assert sleep_delays[1:] == pytest.approx([0.4], abs=0.2)
    assert not [message for _, message in get_log(caplog) if message.startswith("Delaying")]


@pytest.mark.parametrize(
    ["error", "level", "message", "has_traceback"],
    [
        # Raised by aiomqtt, if the connection is lost while waiting for messages. The broker was stopped or it closed
        # the connection, the connection was reset: paho-mqtt reports all of them as an unspecified error (128).
        [
            disconnect_error(),
            logging.ERROR,
            "Connection to MQTT server (broker:1883) lost. Reconnecting.",
            False,
        ],
        # The broker did not answer the ping of the client
        [
            disconnect_error("Keep alive timeout"),
            logging.ERROR,
            "Connection to MQTT server (broker:1883) lost: Keep alive timeout. Reconnecting.",
            False,
        ],
        # Sent by a broker using MQTT 5
        [
            disconnect_error("Server shutting down"),
            logging.ERROR,
            "Connection to MQTT server (broker:1883) lost: Server shutting down. Reconnecting.",
            False,
        ],
        # aiomqtt accepts the error codes of paho-mqtt as well (7: MQTT_ERR_CONN_LOST, 16: MQTT_ERR_KEEPALIVE)
        [
            disconnect_code_error(7),
            logging.ERROR,
            "Connection to MQTT server (broker:1883) lost. Reconnecting.",
            False,
        ],
        [
            disconnect_code_error(16),
            logging.ERROR,
            "Connection to MQTT server (broker:1883) lost: Keep alive timeout. Reconnecting.",
            False,
        ],
        [
            disconnect_code_error(None),
            logging.ERROR,
            "Connection to MQTT server (broker:1883) lost. Reconnecting.",
            False,
        ],
        # Raised by aiomqtt, if subscribing fails, because the connection is gone already. The other error codes of
        # paho-mqtt are logged with its text as well.
        [
            subscribe_error(MQTTErrorCode.MQTT_ERR_NO_CONN),
            logging.ERROR,
            "MQTT server (broker:1883) error: The client is not currently connected (code 4). Reconnecting.",
            False,
        ],
        [
            subscribe_error(MQTTErrorCode.MQTT_ERR_CONN_LOST),
            logging.ERROR,
            "MQTT server (broker:1883) error: The connection was lost (code 7). Reconnecting.",
            False,
        ],
        [
            subscribe_error(99),
            logging.ERROR,
            "MQTT server (broker:1883) error: Unknown error (code 99). Reconnecting.",
            False,
        ],
        # aiomqtt accepts a ReasonCode or no code as well
        [
            subscribe_error(ReasonCode(PacketTypes.SUBACK, "Not authorized")),
            logging.ERROR,
            "MQTT server (broker:1883) error: Not authorized (code 135). Reconnecting.",
            False,
        ],
        [
            subscribe_error(None),
            logging.ERROR,
            "MQTT server (broker:1883) error: Unknown error. Reconnecting.",
            False,
        ],
        # Raised by aiomqtt if the broker rejects the connection. paho-mqtt converts the return code of the CONNACK
        # packet of MQTT 3.1.1 (e.g. 4: bad user name or password) to the reason code of MQTT 5 (134).
        [
            connect_error("Bad user name or password"),
            logging.ERROR,
            "MQTT server (broker:1883) rejected the connection: Bad user name or password (code 134). "
            "Check MQTT_CLIENT_USER and MQTT_CLIENT_PASSWORD. Retrying.",
            False,
        ],
        [
            connect_error("Not authorized"),
            logging.ERROR,
            "MQTT server (broker:1883) rejected the connection: Not authorized (code 135). "
            "Check MQTT_CLIENT_USER and MQTT_CLIENT_PASSWORD. Retrying.",
            False,
        ],
        # The credentials are not the reason for any other rejection
        [
            connect_error("Server unavailable"),
            logging.ERROR,
            "MQTT server (broker:1883) rejected the connection: Server unavailable (code 136). Retrying.",
            False,
        ],
        [
            connect_error("Client identifier not valid"),
            logging.ERROR,
            "MQTT server (broker:1883) rejected the connection: Client identifier not valid (code 133). Retrying.",
            False,
        ],
        # aiomqtt accepts the return code of the CONNACK packet of MQTT 3.1.1 as well
        [
            aiomqtt.exceptions.MqttConnectError(5),
            logging.ERROR,
            "MQTT server (broker:1883) rejected the connection: Not authorized (code 5). "
            "Check MQTT_CLIENT_USER and MQTT_CLIENT_PASSWORD. Retrying.",
            False,
        ],
        [
            aiomqtt.exceptions.MqttConnectError(3),
            logging.ERROR,
            "MQTT server (broker:1883) rejected the connection: Server unavailable (code 3). Retrying.",
            False,
        ],
        # aiomqtt wraps the errors of the socket in an MqttError, that only has the message of the error
        [
            socket_error(ConnectionRefusedError(111, "Connection refused")),
            logging.WARNING,
            "Connection refused by MQTT server (broker:1883). Retrying.",
            False,
        ],
        # The error number depends on the platform, this is macOS
        [
            socket_error(ConnectionRefusedError(61, "Connection refused")),
            logging.WARNING,
            "Connection refused by MQTT server (broker:1883). Retrying.",
            False,
        ],
        # Any other error of the socket is an expected condition of the network as well and logged without a traceback
        [
            socket_error(OSError(113, "No route to host")),
            logging.WARNING,
            "Connection to MQTT server (broker:1883) failed: [Errno 113] No route to host. Retrying.",
            False,
        ],
        [
            socket_error(OSError(101, "Network is unreachable")),
            logging.WARNING,
            "Connection to MQTT server (broker:1883) failed: [Errno 101] Network is unreachable. Retrying.",
            False,
        ],
        # The hostname of the broker cannot be resolved
        [
            socket_error(socket.gaierror(-2, "Name or service not known")),
            logging.WARNING,
            "Connection to MQTT server (broker:1883) failed: [Errno -2] Name or service not known. Retrying.",
            False,
        ],
        # The certificate of the broker is not trusted
        [
            socket_error(ssl.SSLCertVerificationError(1, "certificate verify failed")),
            logging.WARNING,
            "Connection to MQTT server (broker:1883) failed: certificate verify failed. Retrying.",
            False,
        ],
        [
            aiomqtt.MqttError("Operation timed out"),
            logging.WARNING,
            "Connection to MQTT server (broker:1883) timed out. Retrying.",
            False,
        ],
        # The timeout of aiomqtt has a `TimeoutError` as its context, which is an `OSError` as well
        [
            timeout_error(),
            logging.WARNING,
            "Connection to MQTT server (broker:1883) timed out. Retrying.",
            False,
        ],
        # Any other error is not expected
        [
            aiomqtt.MqttError("Disconnected during message iteration"),
            logging.ERROR,
            "Connection error. Retrying.",
            True,
        ],
    ],
)
@pytest.mark.parametrize("stage", ["connect_error", "subscribe_error", "error"])
# pylint: disable-next=too-many-arguments,too-many-positional-arguments
def test_producer_reconnects_after_error(stage, error, level, message, has_traceback, monkeypatch, caplog):
    """
    Test that the producer logs the error and reconnects, no matter if the error is raised while connecting, while
    subscribing or while waiting for messages.
    """
    broker = FakeBroker(Session(**{stage: error}), Session(payloads=(VALID_PAYLOAD,)))

    events = run_producer(monkeypatch, broker)

    assert len(events) == 1  # The event of the second session
    assert len(broker.clients) == 3
    assert [(record.levelno, record.getMessage()) for record in caplog.records] == [(level, message)]
    assert (caplog.records[0].exc_info is not None) == has_traceback


@pytest.mark.parametrize("suback", ["Granted QoS 0", "Granted QoS 1", "Granted QoS 2"])
def test_producer_accepts_any_granted_qos(suback, monkeypatch, caplog):
    """
    Test that a broker, that grants a lower QoS than the one requested, is not an error. RabbitMQ always grants QoS 1,
    when asked for QoS 2.
    """
    broker = FakeBroker(Session(suback=suback, payloads=(VALID_PAYLOAD,)))

    with caplog.at_level(logging.DEBUG):
        events = run_producer(monkeypatch, broker)

    assert len(events) == 1
    assert get_log(caplog)[2] == (logging.DEBUG, f"Subscribed to 'sensors/#': {suback}.")
    assert not [record for record in caplog.records if record.levelno >= logging.WARNING]


@pytest.mark.parametrize(
    ["suback", "message"],
    [
        # The only failure known to MQTT 3.1.1 (0x80). Sent by RabbitMQ, if the user must not read the topic.
        [
            "Unspecified error",
            "MQTT server (broker1:1883) rejected the subscription to 'sensors/#': Unspecified error (code 128). "
            "Check the permissions of the MQTT user. Retrying.",
        ],
        # The other reasons are sent by a broker using MQTT 5
        [
            "Not authorized",
            "MQTT server (broker1:1883) rejected the subscription to 'sensors/#': Not authorized (code 135). "
            "Check the permissions of the MQTT user. Retrying.",
        ],
        [
            "Topic filter invalid",
            "MQTT server (broker1:1883) rejected the subscription to 'sensors/#': Topic filter invalid (code 143). "
            "Retrying.",
        ],
        # An answer without a reason code violates the protocol. It must not stop the logger.
        [
            None,
            "MQTT server (broker1:1883) did not tell, whether it accepted the subscription to 'sensors/#'. Retrying.",
        ],
    ],
)
def test_producer_reconnects_after_rejected_subscription(suback, message, monkeypatch, caplog, sleep_delays):
    """
    Test that the producer logs a subscription rejected by the broker, which is not raised by aiomqtt, and tries again
    after the reconnect interval. RabbitMQ closes the connection after rejecting the subscription, which is not logged
    as another error.
    """
    broker = FakeBroker(Session(suback=suback, error=disconnect_error()), Session(payloads=(VALID_PAYLOAD,)))

    with caplog.at_level(logging.INFO):
        events = run_producer(monkeypatch, broker, create_config("broker1,broker2:1884"), reconnect_interval=3)

    assert len(events) == 1  # The event of the second session
    assert len(broker.clients) == 3
    assert broker.clients[0].was_connected and not broker.clients[0].connected
    assert sleep_delays[0] == 0
    assert sleep_delays[1:] == pytest.approx([3, 3], abs=0.5)
    assert get_log(caplog)[:5] == [
        (logging.INFO, "Connecting producer to MQTT broker at 'broker1:1883'."),
        (logging.INFO, "Successfully connected producer to MQTT broker at 'broker1:1883'."),
        (logging.ERROR, message),
        (logging.INFO, "Delaying reconnect by 3 s."),
        (logging.INFO, "Connecting producer to MQTT broker at 'broker2:1884'."),
    ]
    assert all(record.exc_info is None for record in caplog.records)
    assert "secret" not in caplog.text


def test_producer_leaves_broker_that_keeps_the_connection_after_rejecting_the_subscription(monkeypatch, caplog):
    """
    Test that the producer does not stay connected to a broker, that rejects the subscription, but keeps the connection
    open. The producer would wait for messages, that are never sent. It disconnects and tries again.
    """
    broker = FakeBroker(Session(suback="Unspecified error", keep_open=True), Session(payloads=(VALID_PAYLOAD,)))

    events = run_producer(monkeypatch, broker, reconnect_interval=0.1)

    assert len(events) == 1  # The event of the second session
    assert len(broker.clients) == 3
    assert broker.clients[0].was_connected and not broker.clients[0].connected
    assert [(record.levelno, record.getMessage()) for record in caplog.records] == [
        (
            logging.ERROR,
            "MQTT server (broker:1883) rejected the subscription to 'sensors/#': Unspecified error (code 128). "
            "Check the permissions of the MQTT user. Retrying.",
        )
    ]


def test_producer_logs_connection_refused_by_real_client(caplog):
    """
    Test the producer with the real `aiomqtt.Client` and a port, that refuses the connection. This makes sure, that the
    exception raised by the fake client above is the one raised by aiomqtt.
    """

    class Notifier(logging.Handler):
        """Tells the test, that the producer has logged a message other than the connection attempt."""

        def __init__(self, event: asyncio.Event):
            super().__init__(level=logging.WARNING)
            self.__event = event

        def emit(self, record: logging.LogRecord) -> None:
            self.__event.set()

    async def scenario(port: int) -> None:
        failed = asyncio.Event()
        notifier = Notifier(failed)
        logger = logging.getLogger("database_logger")
        logger.addHandler(notifier)
        try:
            producer = DatabaseLogger().mqtt_producer(
                create_config(f"127.0.0.1:{port}"), asyncio.Queue(), reconnect_interval=2 * TEST_TIMEOUT
            )
            await run_until(producer, failed.wait())
        finally:
            logger.removeHandler(notifier)

    # A socket, that is bound, but does not listen, refuses connections and keeps the port from being used by others
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as closed:
        closed.bind(("127.0.0.1", 0))
        port = closed.getsockname()[1]
        with caplog.at_level(logging.WARNING):
            asyncio.run(scenario(port))

    assert get_log(caplog) == [(logging.WARNING, f"Connection refused by MQTT server (127.0.0.1:{port}). Retrying.")]
    assert caplog.records[0].exc_info is None


def test_producer_reconnects_when_the_stream_of_messages_ends(monkeypatch):
    """
    Test that the producer reconnects, if the client stops delivering messages without raising an error.
    """
    broker = FakeBroker(Session(payloads=(VALID_PAYLOAD,)), Session(payloads=(VALID_PAYLOAD,)))

    events = run_producer(monkeypatch, broker)

    assert len(events) == 2
    assert len(broker.clients) == 3


def test_producer_keeps_unread_messages(monkeypatch):
    """
    Test that the messages, that were received, but not read, when the connection is closed, are put into the queue.
    """
    broker = FakeBroker(Session(payloads=('{"value": 1}',), unread=('{"value": 2}', "not json", '{"value": 3}')))

    assert run_producer(monkeypatch, broker) == [{"value": 1}, {"value": 2}, {"value": 3}]


def test_producer_disconnects_when_cancelled(monkeypatch):
    """
    Test that the connection to the broker is closed, if the producer is cancelled by the shutdown of the logger, or if
    there was an error.
    """
    broker = FakeBroker(Session(error=disconnect_error()))
    connected = []
    monkeypatch.setattr(database_logger, "MqttClient", broker.connect)

    async def scenario():
        producer = asyncio.ensure_future(DatabaseLogger().mqtt_producer(create_config(), asyncio.Queue(), 0))
        await asyncio.wait_for(broker.exhausted.wait(), TEST_TIMEOUT)
        connected.extend(client.connected for client in broker.clients)
        producer.cancel()
        with pytest.raises(asyncio.CancelledError):
            await producer

    asyncio.run(scenario())

    assert connected == [False, True]
    assert [client.connected for client in broker.clients] == [False, False]


def test_producer_waits_for_space_in_the_queue(monkeypatch):
    """
    Test that the producer does not drop events, if the consumers cannot keep up.
    """
    broker = FakeBroker(Session(payloads=('{"value": 1}', '{"value": 2}', '{"value": 3}')))
    monkeypatch.setattr(database_logger, "MqttClient", broker.connect)

    async def scenario() -> list:
        queue: asyncio.Queue = asyncio.Queue(maxsize=1)
        producer = asyncio.ensure_future(DatabaseLogger().mqtt_producer(create_config(), queue))
        events = [await asyncio.wait_for(queue.get(), TEST_TIMEOUT) for _ in range(3)]
        producer.cancel()
        with pytest.raises(asyncio.CancelledError):
            await producer
        return events

    assert asyncio.run(scenario()) == [{"value": 1}, {"value": 2}, {"value": 3}]


def test_calculate_timeout():
    """
    Test that the time already spent since the last connection attempt is deducted from the reconnect interval.
    """

    async def scenario() -> list[float]:
        now = asyncio.get_running_loop().time()
        # pylint: disable=protected-access
        return [
            DatabaseLogger._calculate_timeout(now, 3),
            DatabaseLogger._calculate_timeout(now - 1, 3),
            DatabaseLogger._calculate_timeout(now - 3, 3),
            DatabaseLogger._calculate_timeout(now - 10, 3),
            DatabaseLogger._calculate_timeout(now, 0),
        ]

    timeouts = asyncio.run(scenario())

    assert timeouts[:2] == pytest.approx([3, 2], abs=0.5)
    assert timeouts[2:] == [0, 0, 0]
