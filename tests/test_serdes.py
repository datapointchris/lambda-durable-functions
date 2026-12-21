"""The custom SerDes that carries a dataclass through a checkpoint."""

import datetime as dt
from dataclasses import dataclass

import pytest
from aws_durable_execution_sdk_python.serdes import SerDesContext

from landing_zone.logic import Manifest
from landing_zone.serdes import DataclassSerDes


@dataclass
class Stamped:
    at: dt.datetime
    label: str


@pytest.fixture
def ctx() -> SerDesContext:
    return SerDesContext()


def test_a_manifest_round_trips_through_the_custom_serdes(ctx):
    serdes = DataclassSerDes(Manifest)
    original = Manifest(run_id='run-1', keys=('landing/a.csv', 'landing/b.csv'), total_bytes=30)
    assert serdes.deserialize(serdes.serialize(original, ctx), ctx) == original


def test_the_tuple_field_survives_as_a_tuple(ctx):
    serdes = DataclassSerDes(Manifest)
    original = Manifest('run-1', ('landing/a.csv',), 10)
    assert isinstance(serdes.deserialize(serdes.serialize(original, ctx), ctx).keys, tuple)


def test_a_datetime_field_is_preserved_rather_than_stringified(ctx):
    serdes = DataclassSerDes(Stamped)
    original = Stamped(at=dt.datetime(2026, 1, 1, 12, 30), label='x')
    assert isinstance(serdes.deserialize(serdes.serialize(original, ctx), ctx).at, dt.datetime)
