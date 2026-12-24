"""Cluster-scoped dispatch fence and original-node cleanup for sandboxd.

A host must win the immutable placement claim before issuing Start. DELETE
publishes a stop fence before reading that claim. GCS outlives the host and
Serve replicas. A stopped ID cannot be dispatched again in this namespace.
"""

import asyncio
import json
import logging
import time

import ray
from ray.experimental import internal_kv as kv
from ray.experimental.sandbox.backend.sandboxd import NodeClient, instance_id, reclaim
from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy

logger = logging.getLogger(__name__)
_LOOKUP_HOST = object()


class Lease:
    def __init__(self, namespace, sandbox_id):
        self.namespace = "ray.sandboxd." + namespace
        self.id = sandbox_id

    def get(self, kind):
        return kv._internal_kv_get(kind + self.id, namespace=self.namespace)

    def put(self, kind, value=b"1"):
        return kv._internal_kv_put(
            kind + self.id, value, overwrite=False, namespace=self.namespace
        )

    def claim(self, node, owner, ttl):
        data = json.dumps(dict(node=node, owner=owner, expires=time.time() + ttl))
        if self.put("active/", data):
            raise RuntimeError("sandboxd Start already claimed for this ID")

    def binding(self):
        value = self.get("active/")
        return json.loads(value) if value else None

    def stop(self):
        self.put("stop/")

    def stopped(self):
        return bool(self.get("stop/"))

    def mark_known(self):
        self.put("known/")

    def known(self):
        return bool(self.get("known/"))

    def finish(self):
        # Keep the small stop tombstone. Late boot calls must see the fence.
        for kind in ("active/", "known/"):
            kv._internal_kv_del(kind + self.id, namespace=self.namespace)


@ray.remote(num_cpus=0, max_retries=0)
def _cleanup(namespace, sandbox_id, binding):
    if ray.get_runtime_context().get_node_id() != binding["node"]:
        raise RuntimeError("Cleanup requires the original Worker")
    lease = Lease(namespace, sandbox_id)
    client = NodeClient()
    try:
        return reclaim(client, lease, instance_id(sandbox_id), binding["owner"])
    finally:
        client.channel.close()


class Lifecycle:
    def __init__(self, namespace, resolver):
        self.namespace = namespace
        self.resolver = resolver
        self.pending = {}

    def lease(self, sandbox_id):
        return Lease(self.namespace, sandbox_id)

    async def delete(self, sandbox_id, handle=_LOOKUP_HOST):
        lease = self.lease(sandbox_id)
        await asyncio.to_thread(lease.stop)
        if handle is _LOOKUP_HOST:
            handle = await asyncio.to_thread(self.resolver.get, sandbox_id)
        binding = await asyncio.to_thread(lease.binding)
        if binding:
            node = binding["node"]
            # Share in-flight cleanup across polls on this replica. Each RPC
            # and each HTTP wait is bounded. Node loss retains the GCS claim.
            ref = self.pending.get(sandbox_id)
            if ref is None:
                strategy = NodeAffinitySchedulingStrategy(node_id=node, soft=False)
                ref = _cleanup.options(scheduling_strategy=strategy).remote(
                    self.namespace, sandbox_id, binding
                )
                self.pending[sandbox_id] = ref
            try:
                clean = await asyncio.to_thread(ray.get, ref, timeout=2)
            except ray.exceptions.GetTimeoutError:
                return False
            except Exception:
                self.pending.pop(sandbox_id, None)
                logger.warning(
                    "Original-node cleanup pending for %s", sandbox_id, exc_info=True
                )
                return False
            self.pending.pop(sandbox_id, None)
            if not clean:
                return False

        if handle is not None and (
            not binding or handle._actor_id.hex() == binding["owner"]
        ):
            # Do not discard a lease if killing a still-live host fails.
            await asyncio.to_thread(ray.kill, handle)
            self.resolver.forget(sandbox_id)
        await asyncio.to_thread(lease.finish)
        return True

    async def reap(self, sandbox_id):
        lease = self.lease(sandbox_id)
        binding = await asyncio.to_thread(lease.binding)
        if binding is None:
            return
        # Bypass the resolver's fresh-name cache to observe host death.
        try:
            host = await asyncio.to_thread(
                ray.get_actor, sandbox_id, namespace=self.namespace
            )
        except ValueError:
            host = None
        if (
            host is None
            or host._actor_id.hex() != binding["owner"]
            or binding["expires"] <= time.time()
            or await asyncio.to_thread(lease.stopped)
        ):
            await self.delete(sandbox_id, host)

    async def sweep(self):
        while True:
            await asyncio.sleep(10)
            try:
                keys = await asyncio.to_thread(
                    kv._internal_kv_list, "active/", namespace=self.lease("").namespace
                )
            except Exception:
                logger.exception("Could not enumerate sandboxd claims")
                continue
            for key in keys:
                sandbox_id = key.decode().split("/", 1)[1]
                try:
                    await self.reap(sandbox_id)
                except Exception:
                    logger.exception("Will retry sandboxd cleanup for %s", sandbox_id)
