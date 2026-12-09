# -*- coding: utf-8 -*- {{{
# ===----------------------------------------------------------------------===
#
#                 Installable Component of Eclipse VOLTTRON
#
# ===----------------------------------------------------------------------===
#
# Copyright 2025 Battelle Memorial Institute
#
# Licensed under the Apache License, Version 2.0 (the "License"); you may not
# use this file except in compliance with the License. You may obtain a copy
# of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
# WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
# License for the specific language governing permissions and limitations
# under the License.
#
# ===----------------------------------------------------------------------===
# }}}
"""The Resource Bridge Agent: bridges one VOLTTRON device into another, or into OpenFMB on the VOLTTRON bus.

A *bridge* has a source and a target. A device end is a device behind the platform driver: read from its publications
(the ``devices/<device>/all`` polls and the ``/multi`` pushes a served device receives from its peer), written through
``set_multiple_points``. A bus end is a topic on VOLTTRON's own bus carrying messages in the end's alias format, an
OpenFMB profile topic (``openfmb/<module>/<Profile>/<mRID>``) in practice: read from it, or published to it with the
headers of ``icm.resources.openfmb.bus``. The presentation service supplies the chain between the two formats,
scored on the fields each message carries; this agent owns the subscriptions, the writes and publishes, and the policy
(change-only writes, echo suppression, ordered curve batches, per-point error reporting).

Telemetry into a served device (a 2030.5 server, a DNP3 outstation, a Modbus unit the platform serves), control into a
client-role device (a real inverter behind the Modbus master) and OpenFMB profiles in either direction are the same
operation here. Which points a device accepts is its interface's business; refused points come back as errors.
"""
import logging
import sys
import time
from gevent.lock import RLock

from collections import OrderedDict
from dataclasses import dataclass, field
from typing import Any

from pydantic import ValidationError

from importlib.metadata import distribution, PackageNotFoundError
try:
    distribution('volttron-core')
    from volttron.client import Agent
    from volttron.client.messaging.health import STATUS_BAD, STATUS_GOOD
    from volttron.client.vip.agent import Core, RPC
    from volttron.utils import load_config, vip_main
except PackageNotFoundError:
    # The monolithic platform (and der-control-fastlib's compatibility layer) provide the same names here.
    from volttron.platform.agent.utils import load_config, vip_main
    from volttron.platform.messaging.health import STATUS_BAD, STATUS_GOOD
    from volttron.platform.vip.agent import Core, Agent, RPC

from icm.resources.openfmb import bus as openfmb_bus
from icm.resources.assembler import Assembler, Ticker
from icm.resources.resource import ALL, MULTI, DriverSeeder, ResourceWriter, device_topic, message_values, same_value
from icm.transforms import functions as transform_functions
from icm.transforms.parser import TransformParser

from .config import BridgeConfig, ResourceBridgeConfig, EndConfig
from .writer import DeviceWriter, WriteResult

_log = logging.getLogger(__name__)
__version__ = '2.0.0rc0'

DEFAULT_IDENTITY = 'platform.resource_bridge'

__all__ = ['ResourceBridgeAgent', 'device_of', 'leaf_fields', 'message_values', 'same_value']


def leaf_fields(value, prefix: tuple = ()) -> list[str]:
    """Dotted leaf paths of a message (list indices as digits): the field hint for the service's chain scorer."""
    if isinstance(value, dict):
        return [f for k, v in value.items() for f in leaf_fields(v, prefix + (str(k),))]
    if isinstance(value, list):
        return [f for i, v in enumerate(value) for f in leaf_fields(v, prefix + (str(i),))]
    return ['.'.join(prefix)] if prefix else []


def device_of(topic: str) -> str:
    """The device topic behind a publication topic, without the ``devices/`` root: the key both publication topics and
    rpc topics reduce to."""
    topic = topic.strip('/')
    for suffix in (f'/{ALL}', f'/{MULTI}'):
        if topic.endswith(suffix):
            topic = topic[:-len(suffix)]
    return topic[len('devices/'):] if topic.startswith('devices/') else topic


@dataclass
class Chain:
    transform: Any
    path: list[str]
    retention: float
    # (format, path) pairs the chain reads from the target device with target(): provided at run time (_target_views).
    targets: frozenset = frozenset()


@dataclass
class TargetView:
    """How a target device's points read in another format, for the target() references of a bridge's chains."""
    transform: Any                          # target device format -> the referenced format (None: the same format)
    points: dict                            # referenced path -> the device points it is computed from


@dataclass
class End:
    """A bridge end after resolving: what to subscribe to or write/publish, and the format of its messages."""
    config: EndConfig
    format: str
    topics: list[str]                       # subscribed to (source) or published on (bus target)
    rpc_topic: str | None = None            # device target: where set_multiple_points goes
    proto: str | None = None                # bus end: the protobuf message name for the headers
    parameters: dict = field(default_factory=dict)
    publication_topic: str | None = None    # device target: where the device reports what it holds

    @property
    def bus(self) -> bool:
        return self.config.bus

    @property
    def key(self) -> str:
        """Echo and change bookkeeping key: the device behind a device end, the topic of a bus end."""
        return self.topics[0] if self.bus else device_of(self.rpc_topic or self.topics[0])


@dataclass
class Bridge:
    config: BridgeConfig
    source: End
    target: End
    chains: 'OrderedDict[frozenset, Chain]' = field(default_factory=OrderedDict)
    callbacks: list = field(default_factory=list)
    stopped: bool = False       # set by _stop_bridge; a late message on a subscription not yet dropped is ignored
    assembler: Any = None       # when the bridge has a delivery policy other than each: decides when arrivals become a message
    ticker: Any = None          # runs the assembler's clock for complete(max_wait) and interval
    seeder: Any = None          # a device source's last values from the driver, for what was published before we listened
    # Relays of one bridge run in order, one at a time, in their own greenlets: a slow write (a batch of DNP3 operates
    # can take minutes) must not hold the agent's subscription loop, which delivers every bridge's messages.
    lock: 'RLock' = field(default_factory=lambda: RLock())
    # Counters for the statistics RPC: what this bridge has seen and done since it was started.
    stats: dict = field(default_factory=lambda: {'messages': 0, 'transform_errors': 0, 'writes': 0, 'publishes': 0,
                                                 'points_written': 0, 'points_skipped': 0, 'points_refused': 0,
                                                 'last_message': None, 'last_write': None, 'last_error': None})

    @property
    def key(self) -> str:
        return self.config.key

    def describe(self) -> dict:
        return {'name': self.key, 'source': self.config.source.uai, 'target': self.config.target.uai, 'enabled': self.config.enabled,
                'active': True, 'source_format': self.source.format, 'source_topics': list(self.source.topics), 'source_bus': self.source.bus,
                'target_format': self.target.format, 'target_bus': self.target.bus,
                'target_topic': self.target.topics[0] if self.target.bus else self.target.rpc_topic,
                'chains': [list(c.path) for c in self.chains.values()]}


def bridge_targets(bridge: Bridge) -> set:
    """Every (format, path) the bridge's cached chains read from the target with target()."""
    return set().union(*(c.targets for c in bridge.chains.values())) if bridge.chains else set()


class ResourceBridgeAgent(Agent):
    """Mirrors device publications into other devices, or OpenFMB profiles on the bus, through the service's chains."""
    @Core.receiver('onstart')
    def _start_heartbeat(self, sender, **kwargs):
        # The platform's health service learns of an agent from its heartbeats; without them the status this agent
        # sets never reaches the health listing (nor the configuration UI).
        self.vip.heartbeat.start()


    def __init__(self, config_path: str | None = None, **kwargs):
        super().__init__(**kwargs)
        self.config = ResourceBridgeConfig()
        self.bridges: dict[str, Bridge] = {}
        self.writer = DeviceWriter(self._rpc, self.config.driver)
        # Values this agent wrote, by device then point: a publication that merely confirms one of them within
        # echo_window is not bridged back, which keeps a pair of bridges between two devices from looping.
        self._recent_writes: dict[str, dict[str, tuple[Any, float]]] = {}
        # One ResourceWriter per target device: what the device is known to hold, so only differences are written.
        self._writers: dict[str, ResourceWriter] = {}
        # Target views by (target device, referenced format), and when each device's referenced points were last
        # asked of the driver: a point the device does not implement is not asked for at every message.
        self._target_views: dict[tuple[str, str], TargetView] = {}
        self._target_refreshed: dict[tuple[str, str], float] = {}
        if config_path:
            self.vip.config.set_default('config', load_config(config_path))
        self.vip.config.subscribe(self.configure_main, ['NEW', 'UPDATE'], 'config')

    @property
    def identity(self) -> str:
        identity = getattr(self.core, 'identity', None)
        return identity if isinstance(identity, str) else DEFAULT_IDENTITY

    # ---- configuration -------------------------------------------------------------------------------------------
    def _rpc(self, peer: str, method: str, *args, **kwargs):
        return self.vip.rpc.call(peer, method, *args, **kwargs).get(timeout=self.config.rpc_timeout)

    def _report_bad_status(self, message: str):
        _log.error(message)
        if getattr(self.core, 'connected', False):
            self.vip.health.set_status(STATUS_BAD, message)

    def configure_main(self, _, action: str, contents: dict):
        try:
            new_config = ResourceBridgeConfig(**contents)
        except (ValidationError, TypeError, ValueError) as e:
            self._report_bad_status(f'Validation of the resource bridge configuration failed: {e}')
            return
        for bridge in list(self.bridges.values()):
            self._stop_bridge(bridge)
        for writer in self._writers.values():
            writer.unsubscribe()
        self._writers.clear()               # the driver identity or stale_after may have changed; knowledge is rebuilt
        self._target_views.clear()
        self._target_refreshed.clear()
        self.config = new_config
        self._generation = getattr(self, '_generation', 0) + 1     # retries of an earlier configuration stop here
        self.writer = DeviceWriter(self._rpc, self.config.driver)
        self._warn_shared_targets(self.config.bridges)
        for bridge_config in self.config.bridges:
            if bridge_config.enabled:
                self.core.spawn(self._start_bridge, bridge_config)
        if getattr(self.core, 'connected', False):
            self.vip.health.set_status(STATUS_GOOD, f'{len(self.config.bridges)} bridge(s) configured.')

    def _warn_shared_targets(self, bridges: list[BridgeConfig]):
        """Two enabled bridges into one target may both produce the same target point; if their sources disagree the
        target takes whichever wrote last. Which points, if any, overlap depends on the transforms, so the operator is
        told about the shared target and decides."""
        by_target: dict[str, list[str]] = {}
        for bridge in bridges:
            if bridge.enabled and not bridge.target.bus:
                by_target.setdefault(bridge.target.key, []).append(bridge.key)
        for target, names in by_target.items():
            if len(names) > 1:
                _log.warning(f'Bridges {", ".join(names)} all write to {target}: a point that more than one of them'
                             f' produces holds the value of whichever source reported last.')

    def _resolve(self, uai: list[str], **kwargs) -> dict:
        return self._rpc(self.config.presentation_service, 'resolve', list(uai), **kwargs) or {}

    def _resolve_end(self, bridge: str, end: EndConfig, role: str) -> End | None:
        resolved = end.definition.as_resolved() if end.definition is not None else self._resolve(end.uai)
        if not resolved:
            self._report_bad_status(f'Bridge {bridge}: {end.key} leads to no resource the presentation service knows.')
            return None
        if end.bus:
            # The topic carries messages in the UAI's own (alias) format; a canonical UAI's format is the device's.
            fmt = resolved.get('target_format') or resolved['data_format']
            proto = (resolved.get('codec') or {}).get('proto')
            return End(end, fmt, [end.bus_topic], None, proto, dict(resolved.get('parameters') or {}))
        if role == 'source':
            if not resolved.get('publication_topic'):
                self._report_bad_status(f'Bridge {bridge}: {end.key} leads to a resource without a publication_topic; nothing to bridge.')
                return None
            # The device's base topic: the publication topic less its /all or /multi suffix (a device publishes on one
            # of the two, as its entry says). Both are subscribed to, so a change of publish mode needs no rewiring.
            device = resolved['publication_topic'].rstrip('/')
            for suffix in (ALL, MULTI):
                if device.endswith(f'/{suffix}'):
                    device = device[:-len(suffix) - 1]
                    break
            # The resource's parameters too (a device's nominal_frequency, say): a chain from it binds them like a target's.
            return End(end, resolved['data_format'], [f'{device}/{ALL}', f'{device}/{MULTI}'], resolved.get('rpc_topic'),
                       None, dict(resolved.get('parameters') or {}))
        if not resolved.get('rpc_topic'):
            self._report_bad_status(f'Bridge {bridge}: {end.key} leads to a resource without an rpc_topic; it cannot be written.')
            return None
        return End(end, resolved['data_format'], [], resolved['rpc_topic'], None, dict(resolved.get('parameters') or {}),
                   publication_topic=resolved.get('publication_topic'))

    def _writer_for(self, device: str, rpc_topic: str, publication_topic: str | None) -> ResourceWriter:
        """The change tracker of a target device, shared by every bridge into it and by the write RPC. The memory is
        deliberately per target, not per bridge: when two bridges feed one target values that disagree, each write of
        one makes the other's value a change again, so the target visibly alternates between them at every poll. That
        flapping, together with the shared-target warning at configuration, is how the conflict shows; a per-bridge
        memory would let the later writer win silently and hide that one source's values are being overridden."""
        writer = self._writers.get(device)
        if writer is None:
            writer = ResourceWriter(self, rpc_topic, publication_topic, driver=self.config.driver,
                                    stale_after=self.config.stale_after, rpc_timeout=self.config.rpc_timeout)
            writer.subscribe()
            self._writers[device] = writer
        return writer

    #: Seconds between attempts to build a bridge whose ends did not resolve: the presentation service comes up
    #: beside this agent at platform start and may answer only later, or not know a resource until it has its config.
    RETRY_DELAYS = (5, 10, 20, 40, 60)

    def _start_bridge(self, config: BridgeConfig, attempt: int = 0) -> Bridge | None:
        generation = getattr(self, '_generation', 0)
        try:
            source = self._resolve_end(config.key, config.source, 'source')
            target = self._resolve_end(config.key, config.target, 'target') if source else None
        except BaseException as e:      # gevent's Timeout is not an Exception; an unanswered RPC must not kill the greenlet
            if isinstance(e, (KeyboardInterrupt, SystemExit)):
                raise
            source = target = None
            reason = f'unable to resolve its ends through {self.config.presentation_service}: {e!r}'
        else:
            reason = 'its ends did not resolve' if source is None or target is None else None
        if source is None or target is None:
            delay = self.RETRY_DELAYS[min(attempt, len(self.RETRY_DELAYS) - 1)]
            level = _log.warning if attempt == 0 or attempt % 5 == 0 else _log.debug
            level(f'Bridge {config.key}: {reason}; trying again in {delay} s (attempt {attempt + 1}).')
            if attempt == 0:
                self._report_bad_status(f'Bridge {config.key}: {reason}; retrying.')

            def retry():
                if getattr(self, '_generation', 0) == generation and config.key not in self.bridges:
                    self._start_bridge(config, attempt + 1)
            self.core.spawn_later(delay, retry)
            return None
        bridge = Bridge(config, source, target)
        if config.delivery is not None and config.delivery.kind != 'each':
            bridge.assembler = Assembler(config.delivery, config.points or ())
            if config.delivery.kind == 'interval':
                self._arm_ticker(bridge)
        if not target.bus:
            self._writer_for(target.key, target.rpc_topic, target.publication_topic)   # start learning what it holds
        for topic in source.topics:
            def handle(peer, sender, bus, published_topic, headers, message, _bridge=bridge):
                if not _bridge.stopped:
                    self.core.spawn(self._relay_in_order, _bridge, published_topic, message, headers)
            self.vip.pubsub.subscribe(peer='pubsub', prefix=topic, callback=handle)
            bridge.callbacks.append((topic, handle))
        if bridge.assembler is not None and not source.bus:
            # A device publishes a poll_once or static point once, at configuration: ask the driver for what the device
            # holds now, so the assembler has it although it was published before this bridge listened.
            devices = [d for d in dict.fromkeys(device_topic(t) for t in source.topics) if d]
            bridge.seeder = DriverSeeder(self, self.config.driver, lambda: devices,
                                         lambda: None if bridge.stopped else bridge.assembler, label=f'Bridge {bridge.key}',
                                         grow_required=config.delivery.kind in ('merge', 'trigger'), spawn=self.core.spawn)
            bridge.seeder.request(config.points or None)
        self.bridges[bridge.key] = bridge
        _log.info(f'Bridge {bridge.key}: {source.topics[0]} ({source.format}) -> '
                  f'{target.topics[0] if target.bus else target.rpc_topic} ({target.format}).')
        if getattr(self.core, 'connected', False) and all(b.key in self.bridges for b in self.config.bridges if b.enabled):
            self.vip.health.set_status(STATUS_GOOD, f'{len(self.bridges)} bridge(s) running.')
        return bridge

    def _arm_ticker(self, bridge: Bridge) -> None:
        """Run the assembler's clock when its policy needs one (complete with max_wait, interval): a due emit is relayed
        like an arrival, under the bridge's lock."""
        if bridge.assembler is None or bridge.ticker is not None or bridge.assembler.next_due() is None:
            return

        def on_due(emit):
            with bridge.lock:
                if not bridge.stopped:
                    self._deliver(bridge, bridge.source.topics[0], emit.values, emit.as_header())
                    self._seed_missing(bridge, emit.missing)
        bridge.ticker = Ticker(bridge.assembler, on_due)
        bridge.ticker.start()

    def _stop_bridge(self, bridge: Bridge):
        bridge.stopped = True               # from here on its handlers ignore messages, whatever the unsubscribe does
        if bridge.ticker is not None:
            bridge.ticker.cancel()
            bridge.ticker = None
        for topic, handle in bridge.callbacks:
            try:
                self.vip.pubsub.unsubscribe(peer='pubsub', prefix=topic, callback=handle)
            except Exception as e:                                                    # pragma: no cover
                _log.warning(f'Bridge {bridge.key}: unable to unsubscribe from {topic}: {e!r}')
        self.bridges.pop(bridge.key, None)

    # ---- relaying ------------------------------------------------------------------------------------------------
    def _relay_in_order(self, bridge: Bridge, topic: str, message, headers: dict | None):
        """One bridge's messages are relayed in the order received, each in its own greenlet (see Bridge.lock)."""
        with bridge.lock:
            if not bridge.stopped:
                self.relay(bridge, topic, message, headers)

    def relay(self, bridge: Bridge, topic: str, message, headers: dict | None = None) -> WriteResult | None:
        """Bridge one message of the source: transform it into the target's format and write or publish it."""
        if bridge.source.bus and openfmb_bus.origin_of(headers) == self.identity:
            return None                                                   # our own publish on a topic we also read
        values = message_values(message)
        bridge.stats['messages'] += 1
        bridge.stats['last_message'] = time.time()
        if values is None:
            _log.warning(f'Bridge {bridge.key}: ignoring a message on {topic} that is not a mapping: {type(message).__name__}')
            return None
        if not bridge.source.bus:
            if bridge.config.points:
                values = {k: v for k, v in values.items() if k in bridge.config.points}
            values = self._without_echoes(bridge.source.key, values)
        if not values:
            return None
        assembly = None
        if bridge.assembler is not None:
            if not bridge.source.bus and bridge.assembler.policy.kind in ('merge', 'trigger'):
                # A device's state is the whole of its points, and a device publishes what changed (a served
                # outstation pushes one point per write). Merging over every point seen gives the chain the device,
                # not the arrival: a stored curve reaches the hub whole, with the index the function names.
                bridge.assembler.required = bridge.assembler.required | frozenset(values)
            emit = bridge.assembler.offer(values)
            self._arm_ticker(bridge)
            if emit is None:
                self._seed_missing(bridge, bridge.assembler.missing())    # e.g. complete waiting for a poll_once point
                return None                                               # the policy is still waiting
            values, assembly = emit.values, emit.as_header()
            result = self._deliver(bridge, topic, values, assembly)
            self._seed_missing(bridge, bridge.assembler.missing())        # the chain may have named fields not yet known
            return result
        return self._deliver(bridge, topic, values, assembly)

    @staticmethod
    def _seed_missing(bridge: Bridge, missing) -> None:
        """Ask the driver for required fields the assembler has no value for (the seeder rate-limits the asks)."""
        if bridge.seeder is not None and missing:
            bridge.seeder.request(missing)

    def _deliver(self, bridge: Bridge, topic: str, values: dict, assembly: dict | None = None) -> WriteResult | None:
        """Run the chain on an assembled set of values and write or publish the result."""
        read_points: set = set()
        try:
            chain = self._chain_for(bridge, values)
            token = None
            if chain.targets and not bridge.target.bus:
                views, read_points = self._target_values(bridge, chain)
                token = transform_functions.target_values.set(views)
            try:
                out = chain.transform.execute(values)
            finally:
                if token is not None:
                    transform_functions.target_values.reset(token)
        except Exception as e:
            bridge.stats['transform_errors'] += 1
            bridge.stats['last_error'] = f'{type(e).__name__}: {e}'
            _log.warning(f'Bridge {bridge.key}: unable to transform {len(values)} fields from {topic}: {e!r}')
            return None
        if not isinstance(out, dict):
            _log.warning(f'Bridge {bridge.key}: the chain produced {type(out).__name__}, not a mapping; nothing written.')
            return None
        out = {k: v for k, v in out.items() if v is not None}   # a point without a value is not a write
        if read_points and read_points & set(out):
            # A point the chain reads from the target (target()) is never also written by it: the write would feed
            # the next message's conversion, and the two would chase each other.
            refused = sorted(read_points & set(out))
            _log.warning(f'Bridge {bridge.key}: not writing {refused}: the chain reads them from the target with target().')
            out = {k: v for k, v in out.items() if k not in read_points}
        if bridge.target.bus:
            return self._publish(bridge, topic, chain, out, assembly)
        tracker = self._writer_for(bridge.target.key, bridge.target.rpc_topic, bridge.target.publication_topic)
        candidates = len(out)
        out = tracker.select(out, force=bridge.config.write_unchanged)
        bridge.stats['points_skipped'] += candidates - len(out)
        if not out:
            return None
        result = self.writer.write(bridge.target.rpc_topic, out)
        bridge.stats['writes'] += 1
        bridge.stats['points_written'] += len(result.written)
        bridge.stats['points_refused'] += len(result.errors)
        bridge.stats['last_write'] = time.time()
        if result.errors:
            bridge.stats['last_error'] = next(iter(result.errors.values()))
        tracker.record(result.written)
        self._remember(bridge.target.key, result.written)
        self._report(bridge, topic, chain, {'target': bridge.target.rpc_topic, **result.as_dict(), **({'assembly': assembly} if assembly else {})})
        if result.errors:
            _log.warning(f'Bridge {bridge.key}: {len(result.written)} written, {len(result.errors)} refused: '
                         f'{dict(list(result.errors.items())[:3])}')
        return result

    def _publish(self, bridge: Bridge, topic: str, chain: Chain, out: dict, assembly: dict | None = None) -> WriteResult:
        """A bus target: the transformed message goes on the target's topic with the OpenFMB-on-bus headers."""
        if not out:
            return WriteResult()
        target_topic = bridge.target.topics[0]
        self.vip.pubsub.publish('pubsub', topic=target_topic, headers=openfmb_bus.headers(bridge.target.proto, self.identity), message=out)
        result = WriteResult(written={k: v for k, v in out.items()})
        bridge.stats['publishes'] += 1
        bridge.stats['points_written'] += len(out)
        bridge.stats['last_write'] = time.time()
        self._report(bridge, topic, chain, {'target': target_topic, 'published': True, **result.as_dict(), **({'assembly': assembly} if assembly else {})})
        return result

    def _report(self, bridge: Bridge, source_topic: str, chain: Chain, body: dict):
        self.vip.pubsub.publish('pubsub', topic=f'{self.config.result_topic_prefix}/{bridge.key}',
                                message={'source': source_topic, 'path': list(chain.path), 'retention': chain.retention, **body})

    def _target_values(self, bridge: Bridge, chain: Chain) -> tuple[dict, set]:
        """What the chain's target() references read: the target device's last known values (its publications, this
        agent's writes, the driver's ``last`` RPC for referenced points not yet seen), seen through the service's chain
        from the device's format to each referenced format. Returns the views by format and the device points read."""
        target = bridge.target
        tracker = self._writer_for(target.key, target.rpc_topic, target.publication_topic)
        views, read_points = {}, set()
        for fmt in sorted({f for f, _ in chain.targets}):
            view = self._target_view(bridge, fmt)
            needed = set().union(*(view.points.get(p, set()) for f, p in chain.targets if f == fmt))
            read_points |= needed
            missing = [p for p in needed if p not in tracker.observed]
            key, now = (target.key, fmt), time.time()
            if missing and now - self._target_refreshed.get(key, 0.0) >= self.config.target_refresh_interval:
                self._target_refreshed[key] = now
                tracker.refresh(missing)
            device = {p: v for p, (v, _) in tracker.observed.items()}
            if view.transform is None:
                views[fmt] = device
            else:
                points = {p: device[p] for p in set().union(*view.points.values()) if p in device} if view.points else device
                views[fmt] = view.transform.execute(points) if points else {}
        return views, read_points

    def _target_view(self, bridge: Bridge, fmt: str) -> TargetView:
        """The chain from the target device's format to ``fmt`` and, per referenced path, the device points it reads."""
        key = (bridge.target.key, fmt)
        view = self._target_views.get(key)
        if view is not None:
            return view
        if fmt == bridge.target.format:
            refs = {p for f, p in bridge_targets(bridge) if f == fmt}
            view = TargetView(None, {p: {p.split('.')[0]} for p in refs})
        else:
            resolved = self._rpc(self.config.presentation_service, 'transform_chain', bridge.target.format, fmt, None) or {}
            schema = resolved.get('transform') or []
            parser = TransformParser(context=dict(bridge.target.parameters))
            points: dict[str, set] = {}
            for mapping in parser.field_map(schema).mappings:
                if mapping.source and mapping.target:
                    points.setdefault('.'.join(map(str, mapping.target)), set()).add(str(mapping.source[0]))
            view = TargetView(parser.build_transform_from_schema(schema) if schema else None, points)
        self._target_views[key] = view
        return view

    def _chain_for(self, bridge: Bridge, values: dict) -> Chain:
        """The chain for this shape of message (its fields), from the service; one per distinct field set is kept."""
        fields = leaf_fields(values)
        key = frozenset(fields)
        if key in bridge.chains:
            bridge.chains.move_to_end(key)
            return bridge.chains[key]
        resolved = self._rpc(self.config.presentation_service, 'transform_chain', bridge.source.format, bridge.target.format, fields) or {}
        parser = TransformParser(context={**bridge.source.parameters, **bridge.target.parameters})
        chain = Chain(parser.build_transform_from_schema(resolved.get('transform') or []),
                      list(resolved.get('path') or [bridge.source.format, bridge.target.format]), float(resolved.get('retention', 1.0)),
                      frozenset(parser.target_references))
        bridge.chains[key] = chain
        if bridge.assembler is not None and resolved.get('transform'):
            # The fields the chain reads are what a complete/merge/trigger policy waits for or fills in, and so are the
            # source fields the registers its expressions refer to come from (a scale factor, a rating, traced back
            # from a later stage); complete does not wait for those.
            sources = parser.field_map(resolved['transform']).sources()
            read = frozenset(str(src[0]) for src in sources if src and str(src[0]) != '#')
            references = frozenset(parser.source_references(resolved['transform']))
            bridge.assembler.required = bridge.assembler.required | read | references
            bridge.assembler.context = bridge.assembler.context | (references - read)
        while len(bridge.chains) > self.config.chain_cache_size:
            bridge.chains.popitem(last=False)
        _log.info(f'Bridge {bridge.key}: {" -> ".join(chain.path)} retains {chain.retention:.0%} of {len(fields)} fields.')
        return chain

    def _without_echoes(self, device: str, values: dict) -> dict:
        recent = self._recent_writes.get(device)
        if not recent:
            return values
        now = time.time()
        kept = {}
        for point, value in values.items():
            written = recent.get(point)
            if written is not None and now - written[1] <= self.config.echo_window and same_value(written[0], value):
                continue                                             # our own write coming back
            kept[point] = value
        return kept

    def _remember(self, device: str, written: dict):
        """For echo suppression: what this agent just wrote to ``device``, and when."""
        if not written:
            return
        now = time.time()
        recent = self._recent_writes.setdefault(device, {})
        for point, value in written.items():
            recent[point] = (value, now)

    # ---- RPC -----------------------------------------------------------------------------------------------------
    @RPC.export
    def local_definitions(self) -> list[dict]:
        """The resources this agent declares on its bridge ends rather than resolving through the presentation service,
        as configured: ``[{bridge, end, uai, definition}]``. A configuration UI that reads the store sees only the
        service's resources; this is how it learns about an agent's own."""
        return [{'bridge': b.key, 'end': role, 'uai': list(end.uai), 'definition': end.definition.model_dump(mode='json')}
                for b in self.config.bridges for role, end in (('source', b.source), ('target', b.target)) if end.definition is not None]

    @RPC.export
    def list_bridges(self) -> list[dict]:
        """The configured bridges, with their resolved ends and the chains used so far."""
        active = {b.key: b.describe() for b in self.bridges.values()}
        return [active.get(c.key, {'name': c.key, 'source': c.source.uai, 'target': c.target.uai, 'enabled': c.enabled, 'active': False})
                for c in self.config.bridges]

    @RPC.export
    def statistics(self) -> dict:
        """Per bridge, what it has seen and done since it started: messages received, transform errors, writes and
        publishes, points written, skipped (the target already held the value) and refused, the times of the last
        message, write and error, and the target points another writer has moved away from the intended value."""
        report = {}
        for key, bridge in self.bridges.items():
            drifted = {}
            if not bridge.target.bus and bridge.target.key in self._writers:
                drifted = {point: {'intended': intended, 'actual': actual}
                           for point, (intended, actual) in self._writers[bridge.target.key].drifted().items()}
            report[key] = {**bridge.stats, 'enabled': bridge.config.enabled, 'source': bridge.config.source.uai,
                           'target': bridge.config.target.uai, 'target_bus': bridge.target.bus, 'drifted': drifted}
        return report

    @RPC.export
    def relay_message(self, bridge: str, message, headers: dict | None = None) -> dict:
        """Push one message through a bridge as if its source had published it."""
        found = self.bridges.get(bridge)
        if found is None:
            raise ValueError(f'No active bridge named {bridge!r}; active: {sorted(self.bridges)}')
        result = self.relay(found, found.source.topics[0], message, headers)
        return result.as_dict() if result else WriteResult().as_dict()

    @RPC.export
    def write(self, uai: list[str], message, as_format: str | None = None) -> dict:
        """Write a protocol message to the device ``uai`` leads to: the message is in ``as_format`` (or the format of
        the outermost alias in ``uai``), is transformed into the device's own points and written. Returns the
        write result plus the chain's path and retention."""
        fields = leaf_fields(message)
        resolved = self._resolve(uai, as_format=as_format, direction='write', fields=fields)
        if not resolved.get('rpc_topic'):
            raise ValueError(f'{"/".join(uai)} does not lead to a canonical resource with an rpc_topic; it cannot be written.')
        parser = TransformParser(context=resolved.get('parameters') or {})
        out = parser.build_transform_from_schema(resolved.get('transform') or []).execute(message)
        if not isinstance(out, dict):
            raise ValueError(f'The chain to {resolved["data_format"]} produced {type(out).__name__}, not a device message.')
        result = self.writer.write(resolved['rpc_topic'], out)
        device = device_of(resolved['rpc_topic'])
        self._writer_for(device, resolved['rpc_topic'], resolved.get('publication_topic')).record(result.written)
        self._remember(device, result.written)
        return {'target': resolved['rpc_topic'], 'path': list(resolved.get('path') or []), 'retention': resolved.get('retention'),
                **result.as_dict()}


def main():
    vip_main(ResourceBridgeAgent, identity=DEFAULT_IDENTITY, version=__version__)


if __name__ == '__main__':
    sys.exit(main())
