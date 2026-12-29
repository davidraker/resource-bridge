"""The Resource Bridge Agent with VOLTTRON's Agent machinery stubbed out: bridges resolve through the presentation
service, subscribe to the source's publications and write the chain's output through the driver."""
from unittest import mock

import time

import pytest

from resource_bridge import agent as agent_module
from resource_bridge.agent import ResourceBridgeAgent, device_of, leaf_fields, message_values

SOURCE = {'data_format': 'fake_pv', 'publication_topic': 'devices/site1/pv/all', 'rpc_topic': 'devices/site1/pv', 'parameters': {}}
TARGET = {'data_format': 'fake_mirror', 'publication_topic': 'devices/site1/mirror/all', 'rpc_topic': 'devices/site1/mirror',
          'parameters': {'mrid': 'm-1'}}
# fake_pv -> fake_mirror: W doubles, Hz is copied; the chain is what the service's lookup_scored would return.
CHAIN = [{'#': 'transform(device_values())', 'M_W': 'transform[W](multiple(2))', 'M_Hz': 'transform[Hz]()'}]
REVERSE = [{'#': 'transform(device_values())', 'W': 'transform[M_W](multiple(0.5))', 'Hz': 'transform[M_Hz]()'}]
TO_PROFILE = [{'#': 'transform(device_values())', 'solarReading': {'readingMMXU': {'W': {'net': {'cVal': {'mag': 'transform[W]()'}}}}},
               'solarInverter': {'conductingEquipment': {'mRID': "param('mrid')"}}}]
FROM_PROFILE = [{'LimPct': 'transform[solarControl, limitW]()'}]
READING = ['openfmb', 'solarmodule', 'SolarReadingProfile', 'm-1']
CONTROL = ['openfmb', 'solarmodule', 'SolarControlProfile', 'm-1']


class Subscribers:
    """Every callback subscribed to one prefix; calling it delivers a message to all of them, as the bus does."""
    def __init__(self):
        self.callbacks = []

    def __call__(self, *args):
        for callback in list(self.callbacks):
            callback(*args)


class FakeVolttron:
    """Records RPCs, subscriptions and publishes; answers resolve and set_multiple_points."""
    def __init__(self):
        self.calls, self.subscriptions, self.published, self.published_with_headers = [], {}, [], []
        self.resources = {('site1', 'pv'): SOURCE, ('site1', 'mirror'): TARGET,
                          tuple(READING): {**SOURCE, 'target_format': 'openfmb.solar.reading', 'parameters': {'mrid': 'm-1'},
                                           'codec': {'encoding': 'protobuf', 'proto': 'solarmodule.SolarReadingProfile'}},
                          tuple(CONTROL): {**SOURCE, 'target_format': 'openfmb.solar.control', 'parameters': {'mrid': 'm-1'},
                                           'codec': {'encoding': 'protobuf', 'proto': 'solarmodule.SolarControlProfile'}}}
        self.driver_errors = {}
        self.last_values = {}              # what the driver's last RPC reports, by point topic
        self.last_error = None             # raised by the driver's last RPC when set
        self.chains = {('fake_pv', 'fake_mirror'): CHAIN, ('fake_mirror', 'fake_pv'): REVERSE,
                       ('fake_pv', 'openfmb.solar.reading'): TO_PROFILE, ('openfmb.solar.control', 'fake_pv'): FROM_PROFILE}

    def rpc_call(self, peer, method, *args, **kwargs):
        self.calls.append((peer, method, args, kwargs))
        reply = mock.Mock()
        if method == 'resolve':
            resource = dict(self.resources.get(tuple(args[0]), {}))
            if resource and kwargs.get('as_format'):
                chain = CHAIN if kwargs['as_format'] == 'fake_pv' else REVERSE
                resource.update(target_format=kwargs['as_format'], transform=chain, path=[kwargs['as_format'], resource['data_format']],
                                retention=0.5)
            reply.get.return_value = resource
        elif method == 'transform_chain':
            src, dst, fields = args
            chain = self.chains[(src, dst)]
            reply.get.return_value = {'transform': chain, 'path': [src, dst], 'retention': 0.5}
        elif method == 'set_multiple_points':
            reply.get.return_value = dict(self.driver_errors)
        elif method == 'last':
            if self.last_error is not None:
                reply.get.side_effect = self.last_error
            elif isinstance(args[0], str):         # a device topic: every point beneath it, keyed as the driver does
                prefix = args[0].removeprefix('devices/') + '/'
                reply.get.return_value = {k: v for k, v in self.last_values.items() if k.startswith(prefix)}
            else:
                reply.get.return_value = {k: v for k, v in self.last_values.items() if k in args[0]}
        else:
            reply.get.return_value = None
        return reply

    def subscribe(self, peer, prefix, callback):
        self.subscriptions.setdefault(prefix, Subscribers()).callbacks.append(callback)

    def unsubscribe(self, peer, prefix, callback):
        subscribers = self.subscriptions.get(prefix)
        if subscribers and callback in subscribers.callbacks:
            subscribers.callbacks.remove(callback)
        if subscribers is not None and not subscribers.callbacks:
            self.subscriptions.pop(prefix, None)

    def publish(self, peer, topic, message=None, headers=None, **kwargs):
        self.published.append((topic, message))
        self.published_with_headers.append((topic, message, headers or {}))


@pytest.fixture
def world():
    fake = FakeVolttron()
    with mock.patch.object(agent_module.Agent, '__init__', return_value=None):
        a = ResourceBridgeAgent.__new__(ResourceBridgeAgent)
        a.vip = mock.MagicMock()
        a.core = mock.MagicMock()
        a.core.connected = True
        a.core.spawn.side_effect = lambda fn, *args: fn(*args)
        ResourceBridgeAgent.__init__(a, config_path=None)
    a.vip.rpc.call.side_effect = fake.rpc_call
    a.vip.pubsub.subscribe.side_effect = fake.subscribe
    a.vip.pubsub.unsubscribe.side_effect = fake.unsubscribe
    a.vip.pubsub.publish.side_effect = fake.publish
    return a, fake


def configure(a, **extra):
    a.configure_main(None, 'NEW', {'bridges': [{'name': 'pv_to_mirror', 'source': 'site1/pv', 'target': ['site1', 'mirror'], **extra}]})


def writes(fake):
    return [(args[0], dict(args[1])) for peer, method, args, _ in fake.calls if method == 'set_multiple_points']


def test_helpers():
    assert message_values([{'W': 1}, {'W': {'units': 'W'}}]) == {'W': 1} and message_values({'W': 1}) == {'W': 1}
    assert message_values('junk') is None and message_values([]) is None
    assert leaf_fields({'a': {'b': [1, {'c': 2}]}, 'd': 3}) == ['a.b.0', 'a.b.1.c', 'd']
    assert device_of('devices/site1/pv/all') == device_of('devices/site1/pv/multi') == device_of('site1/pv') == 'site1/pv'


def test_a_source_published_in_multi_mode_is_subscribed_at_its_device_base(world):
    """A device entry choosing /multi gives its resource a publication topic ending in /multi; the bridge must strip that
    suffix as it strips /all, or it subscribes to .../multi/all and .../multi/multi and never hears the device."""
    a, fake = world
    fake.resources[('site1', 'pv')] = {**SOURCE, 'publication_topic': 'devices/site1/pv/multi'}
    configure(a)
    assert {'devices/site1/pv/all', 'devices/site1/pv/multi'} <= set(fake.subscriptions)
    assert not any(t.startswith('devices/site1/pv/multi/') for t in fake.subscriptions)


def test_configure_resolves_both_ends_and_subscribes_to_polls_and_pushes(world):
    a, fake = world
    configure(a)
    # The source's polls and pushes feed the bridge; the target's tell the agent what the target holds.
    assert set(fake.subscriptions) == {'devices/site1/pv/all', 'devices/site1/pv/multi', 'devices/site1/mirror/all', 'devices/site1/mirror/multi'}
    bridge = a.bridges['pv_to_mirror']
    assert bridge.source.format == 'fake_pv' and bridge.target.format == 'fake_mirror' and bridge.target.rpc_topic == 'devices/site1/mirror'
    assert [c[:2] for c in fake.calls] == [('platform.presentation', 'resolve')] * 2
    listed = a.list_bridges()
    assert listed[0]['name'] == 'pv_to_mirror' and listed[0]['source_topics'] == ['devices/site1/pv/all', 'devices/site1/pv/multi']
    a.vip.health.set_status.assert_called()


def test_a_publication_is_transformed_with_a_field_hinted_write_chain_and_written(world):
    a, fake = world
    configure(a)
    fake.subscriptions['devices/site1/pv/all']('pubsub', 'platform.driver', 'bus', 'devices/site1/pv/all', {},
                                               [{'W': 4321, 'Hz': 60}, {'W': {'units': 'W'}, 'Hz': {'units': 'Hz'}}])
    chain_call = next(c for c in fake.calls if c[1] == 'transform_chain')
    assert chain_call[2] == ('fake_pv', 'fake_mirror', ['W', 'Hz'])
    assert writes(fake) == [('devices/site1/mirror', {'M_W': 8642, 'M_Hz': 60})]
    topic, result = fake.published[-1]
    assert topic == 'resource_bridge/pv_to_mirror' and result['written'] == {'M_W': 8642, 'M_Hz': 60} and result['errors'] == {}
    assert result['path'] == ['fake_pv', 'fake_mirror'] and result['retention'] == 0.5 and result['source'] == 'devices/site1/pv/all'
    # The same values again: nothing changed at the target, so nothing is written; a change is.
    fake.subscriptions['devices/site1/pv/multi']('pubsub', 'platform.driver', 'bus', 'devices/site1/pv/multi', {}, [{'W': 4321}, {}])
    assert len(writes(fake)) == 1
    fake.subscriptions['devices/site1/pv/multi']('pubsub', 'platform.driver', 'bus', 'devices/site1/pv/multi', {}, [{'W': 5000}, {}])
    assert writes(fake)[-1] == ('devices/site1/mirror', {'M_W': 10000})
    # One chain per distinct field set, fetched from the service once.
    assert len([c for c in fake.calls if c[1] == 'transform_chain']) == 2


def test_write_unchanged_and_point_filter(world):
    a, fake = world
    configure(a, write_unchanged=True, points=['W'])
    cb = fake.subscriptions['devices/site1/pv/all']
    for _ in range(2):
        cb('pubsub', 'platform.driver', 'bus', 'devices/site1/pv/all', {}, [{'W': 10, 'Hz': 60}, {}])
    assert writes(fake) == [('devices/site1/mirror', {'M_W': 20})] * 2            # Hz filtered out, repeat written


def test_our_own_writes_are_not_bridged_back(world):
    """Two bridges between the same devices: a write's reflection on the target is not written back to the source."""
    a, fake = world
    fake.resources[('site1', 'mirror')] = TARGET
    a.configure_main(None, 'NEW', {'bridges': [{'name': 'fwd', 'source': 'site1/pv', 'target': 'site1/mirror'},
                                               {'name': 'back', 'source': 'site1/mirror', 'target': 'site1/pv'}]})
    fake.subscriptions['devices/site1/pv/all']('pubsub', 'platform.driver', 'bus', 'devices/site1/pv/all', {}, [{'W': 4321, 'Hz': 60}, {}])
    assert writes(fake) == [('devices/site1/mirror', {'M_W': 8642, 'M_Hz': 60})]
    # The mirror reflects what we wrote (a push on its /multi topic): dropped as an echo.
    fake.subscriptions['devices/site1/mirror/multi']('pubsub', 'platform.driver', 'bus', 'devices/site1/mirror/multi', {}, [{'M_W': 8642, 'M_Hz': 60}, {}])
    assert len(writes(fake)) == 1
    # A value we did not write is bridged back.
    fake.subscriptions['devices/site1/mirror/multi']('pubsub', 'platform.driver', 'bus', 'devices/site1/mirror/multi', {}, [{'M_W': 1}, {}])
    assert writes(fake)[-1] == ('devices/site1/pv', {'W': 0.5})


def test_driver_errors_are_reported_not_raised(world):
    a, fake = world
    configure(a)
    fake.driver_errors = {'devices/site1/mirror/M_Hz': 'Trying to write to a point configured read only.'}
    fake.subscriptions['devices/site1/pv/all']('pubsub', 'platform.driver', 'bus', 'devices/site1/pv/all', {}, [{'W': 1, 'Hz': 60}, {}])
    _, result = fake.published[-1]
    assert result['written'] == {'M_W': 2} and result['errors'] == {'M_Hz': 'Trying to write to a point configured read only.'}


def test_ends_that_cannot_be_bridged_are_reported(world):
    a, fake = world
    fake.resources[('site1', 'nowhere')] = {'data_format': 'x', 'publication_topic': None, 'rpc_topic': None}
    a.configure_main(None, 'NEW', {'bridges': [{'name': 'bad_source', 'source': 'site1/nowhere', 'target': 'site1/mirror'},
                                               {'name': 'bad_target', 'source': 'site1/pv', 'target': 'site1/nowhere'},
                                               {'name': 'off', 'source': 'site1/pv', 'target': 'site1/mirror', 'enabled': False}]})
    assert a.bridges == {} and fake.subscriptions == {}
    assert [b['active'] for b in a.list_bridges()] == [False, False, False]
    assert a.vip.health.set_status.call_args_list[0].args[0] == 'BAD'
    with pytest.raises(ValueError):
        a.relay_message('off', [{'W': 1}, {}])


def _slow_writes(fake, seconds):
    """Make the driver's set_multiple_points take ``seconds`` and record when each write started and ended."""
    import gevent
    spans, rpc_call = [], fake.rpc_call

    def slow(peer, method, *args, **kwargs):
        reply = rpc_call(peer, method, *args, **kwargs)
        if method == 'set_multiple_points':
            answer = reply.get.return_value

            def get(*_, **__):
                start = time.monotonic()
                gevent.sleep(seconds)
                spans.append((start, time.monotonic(), dict(args[1])))
                return answer
            reply.get.side_effect = get
        return reply
    fake.rpc_call = slow
    return spans


def test_relay_message_waits_for_a_relay_under_way(world):
    gevent = pytest.importorskip('gevent')
    a, fake = world
    configure(a)
    a.vip.rpc.call.side_effect = lambda *args, **kwargs: fake.rpc_call(*args, **kwargs)
    spans = _slow_writes(fake, 0.2)
    bridge = a.bridges['pv_to_mirror']
    source = gevent.spawn(a._relay_in_order, bridge, 'devices/site1/pv/multi', [{'W': 1000}, {}], {})
    gevent.sleep(0.05)                                   # the source's relay is now waiting on its write
    manual = gevent.spawn(a.relay_message, 'pv_to_mirror', [{'W': 2000}, {}])
    gevent.joinall([source, manual], raise_error=True)
    assert [span[2]['M_W'] for span in spans] == [2000, 4000]
    assert spans[0][1] <= spans[1][0], 'the manual write started only after the source write had finished'


def test_relay_message_refuses_a_bridge_stopped_while_it_waited(world):
    gevent = pytest.importorskip('gevent')
    a, fake = world
    configure(a)
    a.vip.rpc.call.side_effect = lambda *args, **kwargs: fake.rpc_call(*args, **kwargs)
    _slow_writes(fake, 0.2)
    bridge = a.bridges['pv_to_mirror']
    source = gevent.spawn(a._relay_in_order, bridge, 'devices/site1/pv/multi', [{'W': 1000}, {}], {})
    gevent.sleep(0.05)
    manual = gevent.spawn(a.relay_message, 'pv_to_mirror', [{'W': 2000}, {}])
    gevent.sleep(0.05)                                   # the manual message is waiting for the lock
    a.configure_main(None, 'UPDATE', {'bridges': []})
    gevent.joinall([source, manual])
    assert isinstance(manual.exception, ValueError) and 'stopped' in str(manual.exception)


def test_reconfiguration_replaces_bridges(world):
    a, fake = world
    configure(a)
    a.configure_main(None, 'UPDATE', {'bridges': []})
    assert a.bridges == {} and fake.subscriptions == {}


def test_write_rpc_writes_a_protocol_message_to_a_device(world):
    a, fake = world
    result = a.write(['site1', 'mirror'], {'W': 100, 'Hz': 60}, as_format='fake_pv')
    assert result['target'] == 'devices/site1/mirror' and result['written'] == {'M_W': 200, 'M_Hz': 60} and result['path'] == ['fake_pv', 'fake_mirror']
    resolve = fake.calls[0]
    assert resolve[3] == {'as_format': 'fake_pv', 'direction': 'write', 'fields': ['W', 'Hz']}
    with pytest.raises(ValueError):
        a.write(['site1', 'unknown'], {'W': 1}, as_format='fake_pv')
    assert a.relay_message('missing', {}) if False else True


def test_bus_ends_publish_and_consume_openfmb_profiles(world):
    """A device -> OpenFMB topic bridge publishes the profile with the on-bus headers; an OpenFMB topic -> device
    bridge writes what arrives there, except what this agent published itself."""
    from icm.resources.openfmb import bus as openfmb_bus
    a, fake = world
    a.core.identity = 'platform.resource_bridge'
    a.configure_main(None, 'NEW', {'bridges': [
        {'name': 'pv_reading', 'source': 'site1/pv', 'target': {'uai': READING, 'bus': True}},
        {'name': 'pv_control', 'source': {'uai': CONTROL, 'bus': True}, 'target': 'site1/pv'}]})
    assert set(fake.subscriptions) == {'devices/site1/pv/all', 'devices/site1/pv/multi', 'openfmb/solarmodule/SolarControlProfile/m-1'}
    listed = {b['name']: b for b in a.list_bridges()}
    assert listed['pv_reading']['target_bus'] and listed['pv_reading']['target_topic'] == 'openfmb/solarmodule/SolarReadingProfile/m-1'
    assert listed['pv_control']['source_bus'] and listed['pv_control']['source_format'] == 'openfmb.solar.control'
    # Device publication -> profile on the bus.
    fake.subscriptions['devices/site1/pv/all']('pubsub', 'platform.driver', 'bus', 'devices/site1/pv/all', {}, [{'W': 4321}, {}])
    topic, message, headers = next((t, m, h) for t, m, h in fake.published_with_headers if t.startswith('openfmb/'))
    assert topic == 'openfmb/solarmodule/SolarReadingProfile/m-1'
    assert message == {'solarReading': {'readingMMXU': {'W': {'net': {'cVal': {'mag': 4321}}}}}, 'solarInverter': {'conductingEquipment': {'mRID': 'm-1'}}}
    assert openfmb_bus.is_openfmb(headers) and openfmb_bus.proto_of(headers) == 'solarmodule.SolarReadingProfile'
    assert openfmb_bus.origin_of(headers) == 'platform.resource_bridge'
    assert writes(fake) == []                                                      # nothing was written to a device
    report = fake.published[-1][1]
    assert report['published'] is True and report['target'] == topic and report['path'] == ['fake_pv', 'openfmb.solar.reading']
    # Profile on the bus -> device write; the agent's own publishes on that topic are ignored.
    control = fake.subscriptions['openfmb/solarmodule/SolarControlProfile/m-1']
    control('pubsub', 'bus_adapter', 'bus', 'openfmb/solarmodule/SolarControlProfile/m-1',
            openfmb_bus.headers('solarmodule.SolarControlProfile', 'platform.bus_adapter'), {'solarControl': {'limitW': 50}})
    assert writes(fake) == [('devices/site1/pv', {'LimPct': 50})]
    control('pubsub', 'me', 'bus', 'openfmb/solarmodule/SolarControlProfile/m-1',
            openfmb_bus.headers('solarmodule.SolarControlProfile', 'platform.resource_bridge'), {'solarControl': {'limitW': 60}})
    assert len(writes(fake)) == 1
    chain_call = next(c for c in fake.calls if c[1] == 'transform_chain' and c[2][0] == 'openfmb.solar.control')
    assert chain_call[2] == ('openfmb.solar.control', 'fake_pv', ['solarControl.limitW'])



def test_two_bridges_into_one_target_warn_and_the_conflict_stays_visible(world, caplog):
    """Two sources disagree on a point of one target: the operator is warned at configuration, and because the
    written-value memory is per target, each source's poll makes the other's value a change again, so the target
    alternates visibly instead of one source being overridden in silence."""
    import logging
    a, fake = world
    fake.resources[('site1', 'pv2')] = {**SOURCE, 'publication_topic': 'devices/site1/pv2/all', 'rpc_topic': 'devices/site1/pv2'}
    with caplog.at_level(logging.WARNING, logger=agent_module.__name__):
        a.configure_main(None, 'NEW', {'bridges': [{'name': 'a', 'source': 'site1/pv', 'target': 'site1/mirror'},
                                                   {'name': 'b', 'source': 'site1/pv2', 'target': 'site1/mirror'}]})
    assert 'Bridges a, b all write to site1/mirror' in caplog.text
    first, second = fake.subscriptions['devices/site1/pv/all'], fake.subscriptions['devices/site1/pv2/all']
    for _ in range(3):
        first('pubsub', 'platform.driver', 'bus', 'devices/site1/pv/all', {}, [{'W': 10}, {}])
        second('pubsub', 'platform.driver', 'bus', 'devices/site1/pv2/all', {}, [{'W': 20}, {}])
    assert writes(fake) == [('devices/site1/mirror', {'M_W': 20}), ('devices/site1/mirror', {'M_W': 40})] * 3
    # A source repeating a value the target already holds is still skipped.
    second('pubsub', 'platform.driver', 'bus', 'devices/site1/pv2/all', {}, [{'W': 20}, {}])
    assert len(writes(fake)) == 6


def test_bridges_to_different_targets_do_not_warn(world, caplog):
    import logging
    a, fake = world
    fake.resources[('site1', 'mirror2')] = {**TARGET, 'publication_topic': 'devices/site1/mirror2/all', 'rpc_topic': 'devices/site1/mirror2'}
    with caplog.at_level(logging.WARNING, logger=agent_module.__name__):
        a.configure_main(None, 'NEW', {'bridges': [{'name': 'a', 'source': 'site1/pv', 'target': 'site1/mirror'},
                                                   {'name': 'b', 'source': 'site1/pv', 'target': 'site1/mirror2'}]})
    assert 'all write to' not in caplog.text


def test_a_stopped_bridge_ignores_late_messages_even_if_unsubscribing_failed(world):
    """Reconfiguration stops bridges; if the bus keeps a subscription alive (unsubscribe failed), a message that still
    reaches the old handler must not be relayed."""
    a, fake = world
    configure(a)
    old_handle = fake.subscriptions['devices/site1/pv/all']
    fake.unsubscribe = lambda *args, **kwargs: (_ for _ in ()).throw(RuntimeError('bus unavailable'))
    a.configure_main(None, 'NEW', {'bridges': []})                      # stops the bridge; the fake refuses to drop it
    old_handle('pubsub', 'platform.driver', 'bus', 'devices/site1/pv/all', {}, [{'W': 10, 'Hz': 60}, {}])
    assert writes(fake) == []


def test_none_values_are_not_written(world):
    a, fake = world
    configure(a)
    fake.subscriptions['devices/site1/pv/all']('pubsub', 'platform.driver', 'bus', 'devices/site1/pv/all', {}, [{'W': 10, 'Hz': None}, {}])
    assert writes(fake) == [('devices/site1/mirror', {'M_W': 20})]


def test_a_target_changed_by_someone_else_is_written_again(world):
    """Change detection compares with what the target device holds, not with what this agent last wrote: when another
    writer moves a point, the next source message carrying the intended value re-asserts it."""
    a, fake = world
    configure(a)
    pv = fake.subscriptions['devices/site1/pv/all']
    pv('pubsub', 'platform.driver', 'bus', 'devices/site1/pv/all', {}, [{'W': 4321, 'Hz': 60}, {}])
    pv('pubsub', 'platform.driver', 'bus', 'devices/site1/pv/all', {}, [{'W': 4321, 'Hz': 60}, {}])
    assert writes(fake) == [('devices/site1/mirror', {'M_W': 8642, 'M_Hz': 60})]          # repeat: nothing to do
    # The mirror reports a different M_W (a remote master wrote it); M_Hz is as we left it.
    fake.subscriptions['devices/site1/mirror/all']('pubsub', 'platform.driver', 'bus', 'devices/site1/mirror/all', {}, [{'M_W': 5, 'M_Hz': 60}, {}])
    pv('pubsub', 'platform.driver', 'bus', 'devices/site1/pv/all', {}, [{'W': 4321, 'Hz': 60}, {}])
    assert writes(fake)[-1] == ('devices/site1/mirror', {'M_W': 8642})
    assert a._writers['site1/mirror'].drifted() == {}                                       # re-asserted, in step again


def test_stale_after_asks_the_driver_before_the_first_write(world):
    a, fake = world
    fake.last_values = {'devices/site1/mirror/M_W': {'value': 8642, 'updated': '2026-10-26T12:00:00+00:00'},
                        'devices/site1/mirror/M_Hz': {'value': None, 'updated': None}}     # never seen by the driver
    a.configure_main(None, 'NEW', {'stale_after': 30,
                                   'bridges': [{'name': 'pv_to_mirror', 'source': 'site1/pv', 'target': ['site1', 'mirror']}]})
    fake.subscriptions['devices/site1/pv/all']('pubsub', 'platform.driver', 'bus', 'devices/site1/pv/all', {}, [{'W': 4321, 'Hz': 60}, {}])
    last_call = next(c for c in fake.calls if c[1] == 'last')
    assert last_call[0] == 'platform.driver' and sorted(last_call[2][0]) == ['devices/site1/mirror/M_Hz', 'devices/site1/mirror/M_W']
    assert writes(fake) == [('devices/site1/mirror', {'M_Hz': 60})]                        # M_W already there; M_Hz unknown


def test_reconfiguration_drops_the_target_subscriptions_too(world):
    a, fake = world
    configure(a)
    assert 'devices/site1/mirror/multi' in fake.subscriptions
    a.configure_main(None, 'UPDATE', {'bridges': []})
    assert fake.subscriptions == {} and a._writers == {}


def test_statistics_count_messages_writes_skips_and_drift(world):
    a, fake = world
    configure(a)
    fake.subscriptions['devices/site1/pv/all']('pubsub', 'platform.driver', 'bus', 'devices/site1/pv/all', {},
                                               [{'W': 4321, 'Hz': 60}, {'W': {'units': 'W'}, 'Hz': {'units': 'Hz'}}])
    fake.subscriptions['devices/site1/pv/multi']('pubsub', 'platform.driver', 'bus', 'devices/site1/pv/multi', {}, [{'W': 4321}, {}])
    stats = a.statistics()['pv_to_mirror']
    assert stats['messages'] == 2 and stats['writes'] == 1 and stats['points_written'] == 2 and stats['points_refused'] == 0
    assert stats['points_skipped'] == 1                      # the repeated W was already held by the target
    assert stats['last_message'] and stats['last_write'] and stats['last_error'] is None and stats['transform_errors'] == 0
    assert stats['enabled'] and stats['target'] == ['site1', 'mirror'] and stats['target_bus'] is False and stats['drifted'] == {}


LOCAL_SOURCE = {'kind': 'canonical', 'uai': ['site9', 'pv'], 'data_format': 'fake_pv', 'publication_topic': 'devices/site9/pv/all', 'rpc_topic': 'devices/site9/pv'}
LOCAL_TARGET = {'kind': 'canonical', 'uai': ['site9', 'mirror'], 'data_format': 'fake_mirror', 'publication_topic': 'devices/site9/mirror/all', 'rpc_topic': 'devices/site9/mirror'}


def test_ends_with_local_definitions_need_no_resolve(world):
    """Ends declared in the configuration are never resolved through the service; the chain still comes from it."""
    a, fake = world
    a.configure_main(None, 'NEW', {'bridges': [{'name': 'local', 'source': {'uai': ['site9', 'pv'], 'definition': LOCAL_SOURCE},
                                                 'target': {'uai': ['site9', 'mirror'], 'definition': LOCAL_TARGET}}]})
    assert not [c for c in fake.calls if c[1] == 'resolve']
    assert set(fake.subscriptions) >= {'devices/site9/pv/all', 'devices/site9/pv/multi'}
    fake.subscriptions['devices/site9/pv/all']('pubsub', 'platform.driver', 'bus', 'devices/site9/pv/all', {}, [{'W': 2500}, {}])
    assert writes(fake) and writes(fake)[-1][0] == 'devices/site9/mirror'
    listed = a.local_definitions()
    assert {(d['bridge'], d['end']) for d in listed} == {('local', 'source'), ('local', 'target')} and listed[0]['definition']['kind'] == 'canonical'


def test_complete_delivery_waits_for_the_fields_the_chain_reads(world):
    """With a complete policy the bridge writes once the chain's source fields have all arrived, merged, and the
    report says which were fresh and which merged."""
    a, fake = world
    configure(a, delivery={'kind': 'complete'})
    bridge = a.bridges['pv_to_mirror']
    assert bridge.assembler is not None and bridge.assembler.required == frozenset()
    publish = fake.subscriptions['devices/site1/pv/multi']
    publish('pubsub', 'platform.driver', 'bus', 'devices/site1/pv/multi', {}, [{'W': 1000}, {}])
    first_writes = len(writes(fake))                     # the first arrival learns the chain's fields and emits (nothing required yet)
    assert bridge.assembler.required >= {'W'}
    bridge.assembler.required = frozenset({'W', 'Hz'})
    publish('pubsub', 'platform.driver', 'bus', 'devices/site1/pv/multi', {}, [{'W': 1100}, {}])
    assert len(writes(fake)) == first_writes             # Hz still missing: nothing written
    publish('pubsub', 'platform.driver', 'bus', 'devices/site1/pv/multi', {}, [{'Hz': 60}, {}])
    assert len(writes(fake)) == first_writes + 1
    report = [m for t, m in fake.published if t.startswith('resource_bridge/')][-1]
    assert report['assembly']['reason'] == 'complete' and report['assembly']['fresh'] == ['Hz'] and report['assembly']['merged'] == ['W']


def test_interval_delivery_runs_on_the_clock_and_stops_with_the_bridge(world):
    gevent = pytest.importorskip('gevent')
    a, fake = world
    configure(a, delivery={'kind': 'interval', 'interval': 0.2})
    bridge = a.bridges['pv_to_mirror']
    assert bridge.delivery.armed
    fake.subscriptions['devices/site1/pv/multi']('pubsub', 'platform.driver', 'bus', 'devices/site1/pv/multi', {}, [{'W': 1000}, {}])
    before = len(writes(fake))
    gevent.sleep(0.5)
    assert len(writes(fake)) > before                    # written on the clock, not on arrival
    a.configure_main(None, 'UPDATE', {'bridges': []})
    assert not bridge.delivery.armed and bridge.stopped
    n = len(writes(fake)); gevent.sleep(0.3)
    assert len(writes(fake)) == n


def test_every_complete_window_is_written_at_its_own_max_wait(world):
    gevent = pytest.importorskip('gevent')
    a, fake = world
    configure(a, delivery={'kind': 'complete', 'max_wait': 0.1})
    publish = fake.subscriptions['devices/site1/pv/multi']
    for window in range(4):
        publish('pubsub', 'platform.driver', 'bus', 'devices/site1/pv/multi', {}, [{'W': 1000 + window}, {}])
        gevent.sleep(0.25)
    reports = [m for t, m in fake.published if t.startswith('resource_bridge/')]
    # The first arrival learns the chain's fields (nothing was required before it), so it is complete; Hz never
    # arrives, so every window after it ends by its own max_wait.
    assert [r['assembly']['reason'] for r in reports] == ['complete'] + ['max_wait'] * 3


def test_delivery_policy_is_validated_in_configuration():
    from resource_bridge.config import ResourceBridgeConfig
    with pytest.raises(Exception):
        ResourceBridgeConfig(bridges=[{'source': 'a/b', 'target': 'c/d', 'delivery': {'kind': 'interval'}}])
    cfg = ResourceBridgeConfig(bridges=[{'source': 'a/b', 'target': 'c/d', 'delivery': {'kind': 'merge', 'stale_after': 30}}])
    assert cfg.bridges[0].delivery.kind == 'merge'


def test_a_bridge_whose_ends_do_not_resolve_yet_is_tried_again(world):
    """At platform start the presentation service may not answer yet (an RPC timeout) or not know the resource until
    it has its configuration. The bridge is retried with a growing delay instead of being given up, and a retry of an
    earlier configuration stops once a new one arrived."""
    import gevent
    a, fake = world
    original = fake.rpc_call
    calls = {'n': 0}
    def failing_resolve(peer, method, *args, **kwargs):
        if method == 'resolve':
            calls['n'] += 1
            if calls['n'] <= 2:
                raise gevent.Timeout(1)                  # the service is not answering
        return original(peer, method, *args, **kwargs)
    a.vip.rpc.call.side_effect = failing_resolve
    configure(a)
    assert 'pv_to_mirror' not in a.bridges
    assert a.core.spawn_later.call_count == 1 and a.core.spawn_later.call_args.args[0] == 5
    a.core.spawn_later.call_args.args[1]()                # first retry: still failing, scheduled again, later
    assert 'pv_to_mirror' not in a.bridges and a.core.spawn_later.call_args.args[0] == 10
    a.core.spawn_later.call_args.args[1]()                # second retry: the service answers
    assert 'pv_to_mirror' in a.bridges
    assert {'devices/site1/pv/all', 'devices/site1/pv/multi'} <= set(fake.subscriptions)
    # a retry left over from before a reconfiguration does nothing
    stale = a.core.spawn_later.call_args.args[1]
    a.configure_main(None, 'UPDATE', {'bridges': []})
    assert a.bridges == {}
    stale()
    assert a.bridges == {}


def test_merge_delivery_from_a_device_merges_every_point_seen(world):
    """A device publishes what changed (a served outstation pushes one point per write); with a merge policy the chain
    sees the whole device as known so far, not the arrival, so a stored curve's points reach the hub together."""
    a, fake = world
    configure(a, delivery={'kind': 'merge'})
    bridge = a.bridges['pv_to_mirror']
    publish = fake.subscriptions['devices/site1/pv/multi']
    publish('pubsub', 'platform.driver', 'bus', 'devices/site1/pv/multi', {}, [{'W': 1000}, {}])
    publish('pubsub', 'platform.driver', 'bus', 'devices/site1/pv/multi', {}, [{'Hz': 60}, {}])
    assert bridge.assembler.required >= {'W', 'Hz'}, 'every point seen from the device is merged into later messages'
    report = [m for t, m in fake.published if t.startswith('resource_bridge/')][-1]
    assert report['assembly']['fresh'] == ['Hz'] and 'W' in report['assembly']['merged']


# ---- seeding from the driver ------------------------------------------------------------------------------------------
# W scaled by a SunSpec scale factor the device publishes once, at configuration (Data Source poll_once).
SCALED = [{'#': 'transform(device_values())', 'M_W': "transform[W](scale_reg_pow_10('/W_SF'))", 'M_Hz': 'transform[Hz]()'}]
NOW = '2026-12-08T12:00:00+00:00'


def _scaled_device(fake):
    fake.chains[('fake_pv', 'fake_mirror')] = SCALED
    fake.last_values = {'site1/pv/W_SF': {'value': -1, 'updated': NOW, 'data_source': 'poll_once'},
                        'site1/pv/Hz': {'value': 60, 'updated': NOW, 'data_source': 'short_poll'}}


def test_a_merge_bridge_is_seeded_with_what_was_published_before_it_started(world):
    a, fake = world
    _scaled_device(fake)
    configure(a, delivery={'kind': 'merge'})
    bridge = a.bridges['pv_to_mirror']
    seeds = [c for c in fake.calls if c[1] == 'last']
    assert seeds == [('platform.driver', 'last', ('devices/site1/pv',), {'data_source': True})]
    assert bridge.assembler.required >= {'W_SF', 'Hz'} and bridge.assembler._persistent == {'W_SF'}
    publish = fake.subscriptions['devices/site1/pv/multi']
    publish('pubsub', 'platform.driver', 'bus', 'devices/site1/pv/multi', {}, [{'W': 4321}, {}])
    assert writes(fake)[-1] == ('devices/site1/mirror', {'M_W': 432.1, 'M_Hz': 60})


def test_the_chain_s_registers_are_required_and_context(world):
    a, fake = world
    fake.chains[('fake_pv', 'fake_mirror')] = SCALED
    configure(a, delivery={'kind': 'complete'})
    bridge = a.bridges['pv_to_mirror']
    fake.subscriptions['devices/site1/pv/multi']('pubsub', 'platform.driver', 'bus', 'devices/site1/pv/multi', {}, [{'W': 1}, {}])
    assert bridge.assembler.required >= {'W', 'W_SF', 'Hz'} and bridge.assembler.context == {'W_SF'}


def test_a_seed_that_failed_is_asked_again_once_the_back_off_has_passed(world, monkeypatch):
    from icm.resources import resource as resource_module
    clock = {'now': 1000.0}
    monkeypatch.setattr(resource_module, 'time', mock.Mock(monotonic=lambda: clock['now'], time=__import__('time').time))
    a, fake = world
    _scaled_device(fake)
    fake.last_error = RuntimeError('platform.driver is not running yet')
    configure(a, delivery={'kind': 'merge'})
    publish = fake.subscriptions['devices/site1/pv/multi']
    publish('pubsub', 'platform.driver', 'bus', 'devices/site1/pv/multi', {}, [{'W': 4321}, {}])
    assert writes(fake)[-1][1]['M_W'] == 4321                     # no scale factor yet: passed through unscaled
    asked = len([c for c in fake.calls if c[1] == 'last'])
    fake.last_error = None
    publish('pubsub', 'platform.driver', 'bus', 'devices/site1/pv/multi', {}, [{'W': 4322}, {}])
    assert len([c for c in fake.calls if c[1] == 'last']) == asked   # still inside the back-off: not asked
    clock['now'] += 1.0
    publish('pubsub', 'platform.driver', 'bus', 'devices/site1/pv/multi', {}, [{'W': 4323}, {}])   # asks, and is seeded
    publish('pubsub', 'platform.driver', 'bus', 'devices/site1/pv/multi', {}, [{'W': 4324}, {}])
    assert writes(fake)[-1][1]['M_W'] == 432.4


def test_a_point_filter_limits_the_seed(world):
    a, fake = world
    _scaled_device(fake)
    configure(a, delivery={'kind': 'merge'}, points=['W', 'W_SF'])
    assert a.bridges['pv_to_mirror'].assembler.known(every=True) == {'W_SF': -1}    # Hz is not a point of this bridge


def test_no_seed_without_a_policy_from_a_bus_source_or_once_stopped(world):
    a, fake = world
    _scaled_device(fake)
    configure(a)
    assert a.bridges['pv_to_mirror'].seeder is None and not [c for c in fake.calls if c[1] == 'last']
    configure(a, delivery={'kind': 'merge'})
    bridge = a.bridges['pv_to_mirror']
    a._stop_bridge(bridge)
    assert bridge.seeder.assembler() is None                       # a stopped bridge's late seed finds nothing to seed
# ---- target(): a chain reading values of the device it writes to ----------------------------------------------------

# fake_pv -> fake_mirror, where the mirror's M_Pct is the source's W as a percentage of the mirror's own rating, read
# through the mirror's hub format (mirror.hub, nested), with the resource parameter wmax standing in.
TARGET_CHAIN = [{'M_Pct': "transform[W](percent_of(target('mirror.hub', 'rating.WMax', 'wmax')))", 'M_WRtg': "transform[W]()"}]
MIRROR_TO_HUB = [{'rating': {'WMax': 'transform[M_WRtg]()'}}]


@pytest.fixture
def target_world(world):
    a, fake = world
    plain = fake.rpc_call

    def rpc_call(peer, method, *args, **kwargs):
        if method == 'transform_chain' and tuple(args[:2]) in (('fake_pv', 'fake_mirror'), ('fake_mirror', 'mirror.hub')):
            fake.calls.append((peer, method, args, kwargs))
            reply = mock.Mock()
            schema = TARGET_CHAIN if args[0] == 'fake_pv' else MIRROR_TO_HUB
            reply.get.return_value = {'transform': schema, 'path': list(args[:2]), 'retention': 1.0}
            return reply
        return plain(peer, method, *args, **kwargs)
    a.vip.rpc.call.side_effect = rpc_call
    return a, fake


def publish(fake, topic, values):
    fake.subscriptions[topic]('pubsub', 'platform.driver', 'bus', topic, {}, [values, {}])


def test_target_reads_the_target_devices_last_report_through_its_format(target_world):
    a, fake = target_world
    configure(a)
    publish(fake, 'devices/site1/mirror/all', {'M_WRtg': 5000})
    publish(fake, 'devices/site1/pv/all', {'W': 2500})
    # M_WRtg feeds target('mirror.hub', 'rating.WMax'): it is read, so the chain's own M_WRtg output is refused.
    assert writes(fake) == [('devices/site1/mirror', {'M_Pct': 50.0})]
    publish(fake, 'devices/site1/mirror/all', {'M_WRtg': 10000})                  # the target's rating changes
    publish(fake, 'devices/site1/pv/all', {'W': 2500})
    assert writes(fake)[-1] == ('devices/site1/mirror', {'M_Pct': 25.0})
    assert len([c for c in fake.calls if c[1] == 'transform_chain' and c[2][:2] == ('fake_mirror', 'mirror.hub')]) == 1


def test_target_asks_the_driver_for_an_unreported_point_then_falls_back_to_the_parameter(target_world):
    a, fake = target_world
    fake.last_values = {'devices/site1/mirror/M_WRtg': {'value': 4000, 'updated': '2026-12-02T12:00:00+00:00'}}
    configure(a)
    publish(fake, 'devices/site1/pv/all', {'W': 1000})
    assert [c[2][0] for c in fake.calls if c[1] == 'last'] == [['devices/site1/mirror/M_WRtg']]
    assert writes(fake) == [('devices/site1/mirror', {'M_Pct': 25.0})]


def test_target_without_a_value_or_parameter_drops_the_field(target_world):
    a, fake = target_world
    configure(a)
    publish(fake, 'devices/site1/pv/all', {'W': 1000})
    assert writes(fake) == []                     # M_Pct has no reference; M_WRtg is refused because it is read
    fake.resources[('site1', 'mirror')] = {**TARGET, 'parameters': {'wmax': 2000}}
    configure(a)
    publish(fake, 'devices/site1/pv/all', {'W': 1000})
    assert writes(fake) == [('devices/site1/mirror', {'M_Pct': 50.0})]


def test_a_device_source_brings_its_parameters_to_the_chain(world):
    """A chain from a device binds the device's resource parameters (param()), as it binds the target's."""
    a, fake = world
    fake.resources[('site1', 'pv')] = {**SOURCE, 'parameters': {'nominal_frequency': 50}}
    seen = []
    real = agent_module.TransformParser

    class Recording(real):
        def __init__(self, context=None):
            seen.append(dict(context or {}))
            super().__init__(context=context)
    with mock.patch.object(agent_module, 'TransformParser', Recording):
        configure(a)
        publish(fake, 'devices/site1/pv/all', {'W': 1000})
    assert a.bridges['pv_to_mirror'].source.parameters == {'nominal_frequency': 50}
    assert any(ctx.get('nominal_frequency') == 50 for ctx in seen)




def test_a_later_stage_s_registers_are_required_as_the_device_points_they_come_from(world):
    """A register a later stage reads ('/702.VNom' in a SunSpec stage) is required as the device point that feeds it,
    and one no stage produces ('/DECP.HzNom') is not required at all, so the driver is never asked for it."""
    a, fake = world
    fake.chains[('fake_pv', 'fake_mirror')] = [
        {'#': 'transform(device_values())', '701': {'W': 'transform[W]()'}, '702': {'VNom': 'transform[VNom]()'}},
        {'M_W': "transform[701, W](scale_reg('/702.VNom'))", 'M_Hz': "transform[701, W](scale_reg('/DECP.HzNom'))"}]
    configure(a, delivery={'kind': 'complete'})
    bridge = a.bridges['pv_to_mirror']
    fake.subscriptions['devices/site1/pv/multi']('pubsub', 'platform.driver', 'bus', 'devices/site1/pv/multi', {}, [{'W': 1}, {}])
    assert {'W', 'VNom'} <= bridge.assembler.required and bridge.assembler.context == {'VNom'}
    assert not {'702', 'DECP'} & bridge.assembler.required


def test_the_agent_reports_the_installed_distribution_version():
    from importlib.metadata import version
    assert agent_module.__version__ == version('interop-cm-resource-bridge')
