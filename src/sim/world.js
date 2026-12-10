import { Clock } from './clock.js';
import { Cluster } from './disk.js';
import { Coordinator } from './coordinator.js';
import { NodeAgent } from './agent.js';
import { Pod } from './pod.js';
import { Tracker } from './tracker.js';
import { DEFAULT_CONFIG } from '../config.js';

export function buildWorld(overrides = {}) {
  const config = structuredClone(DEFAULT_CONFIG);
  merge(config, overrides);
  const clock = new Clock();
  clock.horizon = config.fuzz.virtualRunMs;
  const cluster = new Cluster(clock, config);
  const tracker = new Tracker(config);
  const coordinator = new Coordinator(clock, config, tracker, (nodeId) => cluster.getDisk(nodeId));
  const agents = new Map();
  for (const nodeId of ['node-a', 'node-b', 'node-c']) {
    cluster.addNode(nodeId);
    agents.set(nodeId, new NodeAgent(nodeId, coordinator, clock, config));
  }
  const allDisks = [...cluster.nodes.values()].map((n) => n.disk);
  coordinator.startGcLoop(allDisks);
  const sampler = () => {
    tracker.sampleWatermark(coordinator);
    clock.after(config.rpc.gcTickMs, sampler);
  };
  clock.after(config.rpc.gcTickMs, sampler);
  return { clock, cluster, coordinator, agents, allDisks, tracker, config };
}

function merge(target, source) {
  for (const [key, value] of Object.entries(source)) {
    if (value && typeof value === 'object' && !Array.isArray(value)) {
      merge(target[key] ??= {}, value);
    } else {
      target[key] = value;
    }
  }
}

export function makePod(world, nodeId, options = {}) {
  const pod = new Pod({
    scratchId: options.scratchId || 'scratch-1',
    cluster: world.cluster,
    agents: world.agents,
    coordinator: world.coordinator,
    clock: world.clock,
    config: world.config,
    tracker: world.tracker,
    rogue: options.rogue || false
  });
  const startAt = Math.max(options.at ?? 0, world.clock.now);
  world.clock.after(startAt, function* () {
    let dirId = options.dirId;
    if (options.migrateFrom) {
      const moved = yield* world.cluster.migrateDir(options.migrateFrom, nodeId, options.migrateBytes ?? 0);
      dirId = moved.newDirId;
      pod.dirId = dirId;
    }
    let attempts = 0;
    for (;;) {
      try {
        yield* pod.start(nodeId, dirId, options.waitForDetach);
        return;
      } catch (err) {
        attempts += 1;
        if (err.code !== 'LEASE_HELD' || attempts > 50) throw err;
        yield world.clock.sleep(200);
      }
    }
  });
  return pod;
}
