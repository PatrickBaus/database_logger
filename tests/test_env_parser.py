"""
Tests for the input environment variable parser.
"""

import pytest
from pydantic import ValidationError

from typedefs import DatabaseParams, MQTTParams


@pytest.mark.parametrize(
    ["hosts", "result"],
    [
        ["example.com", [("example.com", 1883, False)]],
        ["example.com:1234", [("example.com", 1234, False)]],
        ["example1.com,example2.com", [("example1.com", 1883, False), ("example2.com", 1883, False)]],
        ["example1.com, example2.com", [("example1.com", 1883, False), ("example2.com", 1883, False)]],
        ["example1.com:1234,example2.com", [("example1.com", 1234, False), ("example2.com", 1883, False)]],
        ["example1.com:1234,example2.com:0", [("example1.com", 1234, False), ("example2.com", 1883, False)]],
        ["mqtt://example.com", [("example.com", 1883, False)]],
        ["mqtts://example.com", [("example.com", 8883, True)]],
        ["mqtts://example.com:0", [("example.com", 8883, True)]],
        ["example1.com, MQTTS://example2.com:1234", [("example1.com", 1883, False), ("example2.com", 1234, True)]],
    ],
)
def test_mqtt_hostnames_pass(hosts, result):
    """
    Test parsing hostname(s) from env variables.
    """
    env_params = MQTTParams(hosts=hosts, identifier="foo", username="bar", password="12345")

    assert env_params.hosts == result


@pytest.mark.parametrize(
    ["hosts", "expectation"],
    [
        ["example.com:123456", pytest.raises(ValidationError)],
        ["e^xample.com", pytest.raises(ValidationError)],
        ["example.com:-1", pytest.raises(ValidationError)],
        ["https://example.com", pytest.raises(ValidationError)],
        ["mqtts://", pytest.raises(ValidationError)],
        ["mqtts://mqtts://example.com", pytest.raises(ValidationError)],
    ],
)
def test_mqtt_hostnames_fail(hosts, expectation):
    """
    Test parsing hostname(s) from env variables. Test invalid hostnames.
    """
    with expectation:
        MQTTParams(hosts=hosts, identifier="foo", username="bar", password="12345")


@pytest.mark.parametrize(
    ["host", "result"],
    [
        ["example.com", ("example.com", 5432)],
        ["example.com:1234", ("example.com", 1234)],
    ],
)
def test_database_hostnames_pass(host, result):
    """
    Test parsing hostname(s) from env variables.
    """
    env_params = DatabaseParams(host=host, username="bar", password="12345", database="sensors")

    assert env_params.host == result


@pytest.mark.parametrize(
    ["host", "expectation"],
    [
        ["example1.com,example2.com", pytest.raises(ValidationError)],
        ["mqtts://example.com", pytest.raises(ValidationError)],
        ["example.com:123456", pytest.raises(ValidationError)],
        ["e^xample.com", pytest.raises(ValidationError)],
        ["example.com:-1", pytest.raises(ValidationError)],
    ],
)
def test_database_hostnames_fail(host, expectation):
    """
    Test parsing hostname(s) from env variables. Test invalid hostnames.
    """
    with expectation:
        DatabaseParams(host=host, username="bar", password="12345", database="sensors")
