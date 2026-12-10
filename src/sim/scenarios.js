import { buildWorld, makePod } from './world.js';
import { SimError } from './clock.js';
import { Tracker } from './tracker.js';

export function* scenarioBaseline() {
  const world = buildWorld();
  const disk = world.cluster.getDisk('node-a');
  const horizon = 30_000;
  world.clock.at(0, function* () {
    for (let i = 0; i < 256; i++) {
      yield* disk.rawWrite(world.config.disk.chunkMB, 'data');
    }
  });
  world.clock.run(horizon);
  return {
    name: 'S01_baseline_io',
    world,
    result: Tracker.summarizeIo(disk.ioStats)
  };
}

export function* scenarioProtocolIo() {
  const world = buildWorld();
  const pod = makePod(world, 'node-a', { at: 0 });
  world.clock.at(500, function* () {
    yield* pod.checkpoint();
  });
  world.clock.run(30_000);
  const disk = world.cluster.getDisk('node-a');
  return {
    name: 'S02_protocol_io',
    world,
    pod,
    result: Tracker.summarizeIo(disk.ioStats)
  };
}

export function* scenarioDrainRecover() {
  const world = buildWorld();
  const oldPod = makePod(world, 'node-a', { at: 0 });
  world.clock.run(world.config.checkpoint.intervalMs + 500);
  const dirId = oldPod.dirId;
  const checkpoint = world.coordinator.latestCheckpoint(oldPod.scratchId);
  const replacement = makePod(world, 'node-b', {
    at: oldPod.clock.now + world.config.drain.scheduleMs,
    migrateFrom: dirId,
    migrateBytes: checkpoint?.bytesMB ?? 0
  });
  world.clock.after(oldPod.clock.now, function* () {
    yield* oldPod.drain(replacement);
  });
  world.clock.run();
  return {
    name: 'S03_drain_recover_complete_generation',
    world,
    oldPod,
    replacement,
    result: {
      recoveredGen: replacement.recoveredFrom,
      oldDirId: dirId,
      newDirId: replacement.dirId,
      epochs: [oldPod.epoch, replacement.epoch]
    }
  };
}

export function* scenarioRogueWriter() {
  const world = buildWorld();
  const oldPod = makePod(world, 'node-a', { at: 0, rogue: true });
  world.clock.run(world.config.checkpoint.intervalMs + 500);
  const dirId = oldPod.dirId;
  const checkpoint = world.coordinator.latestCheckpoint(oldPod.scratchId);
  const replacement = makePod(world, 'node-b', {
    at: oldPod.clock.now + world.config.drain.scheduleMs,
    migrateFrom: dirId,
    migrateBytes: checkpoint?.bytesMB ?? 0
  });
  world.clock.after(oldPod.clock.now, function* () {
    yield* oldPod.drain(replacement);
    oldPod.alive = true;
    try {
      yield* oldPod.checkpoint();
      world.tracker.fail('ROGUE_UNFENCED', 'fenced pod committed a checkpoint after lease revocation');
    } catch (err) {
      if (!['FENCE_STALE', 'LOCAL_GATE', 'COMMIT_FENCED'].includes(err.code)) throw err;
      world.tracker.recordFencedCommit(oldPod, err.code);
    }
  });
  world.clock.after(0, function* () {
    while (replacement.readyAt === null) yield world.clock.sleep(100);
    yield world.clock.sleep(100);
    let diskFenceCode = null;
    try {
      const newDisk = world.cluster.diskOfDir(replacement.dirId);
      newDisk.startGeneration(replacement.dirId, oldPod.epoch, 999);
      yield* newDisk.writeChunk(replacement.dirId, oldPod.epoch, 999, 1);
      world.tracker.fail('ROGUE_DISK_BYPASS', 'disk accepted a write from a fenced epoch');
    } catch (err) {
      diskFenceCode = err.code;
      if (err.code !== 'FENCE_STALE') throw err;
      world.tracker.recordFencedCommit(oldPod, err.code);
    }
    void diskFenceCode;
  });
  world.clock.run();
  return {
    name: 'S04_rogue_writer_fenced',
    world,
    oldPod,
    replacement,
    result: {
      localGateRejects: world.tracker.fencedCommits.filter((f) => f.code === 'LOCAL_GATE').length,
      diskFenceRejects: [...world.cluster.nodes.values()]
        .flatMap((node) => node.disk.rejectedWrites)
        .filter((r) => r.reason === 'FENCE_STALE').length
    }
  };
}

export function* scenarioDoubleMount() {
  const world = buildWorld();
  const first = makePod(world, 'node-a', { at: 0, scratchId: 'scratch-x' });
  let conflictCode = null;
  world.clock.at(500, function* () {
    try {
      yield* world.coordinator.attach('scratch-x', 'pod-intruder', first.epoch, first.dirId);
      world.tracker.fail('DOUBLE_MOUNT_ALLOWED', 'two concurrent attachments were accepted');
    } catch (err) {
      conflictCode = err.code;
    }
  });
  world.clock.run();
  return {
    name: 'S05_double_mount_rejected',
    world,
    first,
    result: { conflictCode }
  };
}

export function* scenarioGcSafety() {
  const world = buildWorld();
  const pod = makePod(world, 'node-a', { at: 0 });
  world.clock.run(world.config.checkpoint.intervalMs + 500);
  const dirId = pod.dirId;
  for (let t = world.config.rpc.gcTickMs; t < world.config.rpc.gcTickMs * 4; t += world.config.rpc.gcTickMs) {
    world.clock.at(t, () => world.coordinator.gcTick(world.allDisks));
  }
  world.clock.at(world.config.rpc.gcTickMs * 4, () => {
    world.coordinator.checkpoints.get(pod.scratchId).length = 0;
    pod.forceKill();
  });
  const afterGrace = world.config.rpc.gcTickMs * 4 + world.config.rpc.graceMs + world.config.rpc.gcTickMs;
  world.clock.at(afterGrace, () => world.coordinator.gcTick(world.allDisks));
  world.clock.at(afterGrace + world.config.rpc.gcTickMs, () => world.coordinator.gcTick(world.allDisks));
  world.clock.run();
  const dir = world.cluster.getDisk('node-a').dirs.get(dirId);
  return {
    name: 'S06_gc_never_reclaims_live_refs',
    world,
    pod,
    result: {
      deletedAt: dir.deletedAt,
      tombstonedAt: dir.tombstonedAt,
      hardDeletes: world.tracker.hardDeletes.length
    }
  };
}

export function* scenarioWaiterCap() {
  const world = buildWorld();
  const holder = makePod(world, 'node-a', { at: 0, scratchId: 'scratch-w' });
  let capCode = null;
  world.clock.at(500, function* () {
    try {
      for (let i = 0; i < world.config.bounds.maxWaitersPerScratch + 2; i++) {
        yield* world.coordinator.waitForAttach('scratch-w', `waiter-${i}`);
      }
      world.tracker.fail('WAITER_UNBOUNDED', 'waiter queue grew past configured cap');
    } catch (err) {
      capCode = err.code;
    }
  });
  world.clock.run();
  return {
    name: 'S07_waiter_queue_bounded',
    world,
    holder,
    result: { capCode }
  };
}

export function* scenarioMetadataCap() {
  const world = buildWorld({ checkpoint: { intervalMs: 1_000 } });
  const pod = makePod(world, 'node-a', { at: 0 });
  world.clock.at(1_500, function* () {
    for (let i = 0; i < 6; i++) {
      try {
        yield* pod.checkpoint();
      } catch (err) {
        if (err.code !== 'LOCAL_GATE' && err.code !== 'FENCE_STALE') throw err;
      }
      const list = world.coordinator.checkpoints.get(pod.scratchId);
      for (const stale of list.slice(world.config.bounds.maxRetainedGens)) {
        const disk = world.cluster.getDisk(stale.nodeId);
        disk.deleteGeneration(stale.dirId, stale.gen);
        const index = list.indexOf(stale);
        if (index >= 0) list.splice(index, 1);
      }
    }
  });
  world.clock.run();
  const list = world.coordinator.checkpoints.get('scratch-1');
  return {
    name: 'S08_checkpoint_metadata_bounded',
    world,
    pod,
    result: { retained: list.length, maxGen: list[0]?.gen ?? 0 }
  };
}

export function* scenarioLeaseExpiryFencing() {
  const world = buildWorld();
  const pod = makePod(world, 'node-a', { at: 0 });
  pod.partitioned = true;
  world.clock.run(world.config.lease.ttlMs + world.config.lease.heartbeatMs);
  const heartbeat = world.coordinator.heartbeat(pod.scratchId, pod.epoch);
  let commitCode = null;
  try {
    yield* pod.checkpoint();
  } catch (err) {
    commitCode = err.code;
  }
  return {
    name: 'S09_lease_expiry_closes_writer',
    world,
    pod,
    result: { heartbeat, commitCode }
  };
}

export function* scenarioFuzz() {
  const world = buildWorld();
  const rand = mulberry(world.config.fuzz.seed);
  const scratches = [];
  for (let i = 0; i < world.config.fuzz.scratches; i++) {
    const scratchId = `scratch-fuzz-${i}`;
    const nodeId = `node-${['a', 'b', 'c'][i % 3]}`;
    scratches.push({ scratchId, nodeId });
    world.clock.at(Math.floor(rand() * 500), function* () {
      const pod = makePod(world, nodeId, { scratchId });
      world.fuzzPods ??= [];
      world.fuzzPods.push(pod);
    });
  }
  world.clock.at(20_000, function* () {
    const pods = world.fuzzPods || [];
    for (const pod of pods) {
      if (rand() < 0.7 && pod.state === 'running') {
        const targetNode = ['node-a', 'node-b', 'node-c'].find((n) => n !== pod.nodeId);
        const cp = world.coordinator.latestCheckpoint(pod.scratchId);
        const replacement = makePod(world, targetNode, {
          scratchId: pod.scratchId,
          at: pod.clock.now + Math.floor(rand() * 500),
          migrateFrom: pod.dirId,
          migrateBytes: cp?.bytesMB ?? 0
        });
        yield* pod.drain(replacement);
      }
    }
  });
  world.clock.at(60_000, () => {
    for (const pod of world.fuzzPods || []) {
      if (pod.state === 'running') pod.forceKill();
    }
  });
  world.clock.run(world.config.fuzz.virtualRunMs);
  return {
    name: 'S10_fuzz_randomized_drains',
    world,
    result: {
      commits: world.tracker.commits.length,
      fenced: world.tracker.fencedCommits.length,
      recoveries: world.tracker.recoveries.filter((r) => r.gen !== null).length
    }
  };
}

function mulberry(seed) {
  let a = seed >>> 0;
  return function rand() {
    a |= 0;
    a = (a + 0x6d2b79f5) | 0;
    let t = Math.imul(a ^ (a >>> 15), 1 | a);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

export const ALL_SCENARIOS = [
  scenarioBaseline,
  scenarioProtocolIo,
  scenarioDrainRecover,
  scenarioRogueWriter,
  scenarioDoubleMount,
  scenarioGcSafety,
  scenarioWaiterCap,
  scenarioMetadataCap,
  scenarioLeaseExpiryFencing,
  scenarioFuzz
];

export { SimError };
