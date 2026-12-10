import { SimError, percentile } from './clock.js';

export class Tracker {
constructor(config) {
    this.config = config;
    this.leaseEvents = [];
    this.attachEvents = [];
    this.detachEvents = [];
    this.commits = [];
    this.seals = [];
    this.recoveries = [];
    this.drains = [];
    this.fencedCommits = [];
    this.heartbeatLosses = [];
    this.tombstones = [];
    this.hardDeletes = [];
    this.readyEvents = [];
    this.kills = [];
    this.violations = [];
    this.watermarks = [];
  }

  fail(code, message, context = {}) {
    const violation = { code, message, context, t: null };
    this.violations.push(violation);
    throw new SimError(code, message);
  }

  recordLease(scratchId, epoch, podId) {
    const overlapping = this.leaseEvents.find(
      (e) => e.scratchId === scratchId && e.epoch === epoch && e.end === null
    );
    if (overlapping) {
      this.fail('INV_SINGLE_WRITER', `two live leases at epoch ${epoch} for ${scratchId}`);
    }
    this.leaseEvents.push({ scratchId, epoch, podId, start: null, end: null });
  }

  recordExpire(scratchId, epoch, t) {
    const event = this.#openLease(scratchId, epoch);
    if (event) event.end = t;
  }

  recordRevoke(scratchId, epoch, t) {
    const event = this.#openLease(scratchId, epoch);
    if (event) event.end = t;
  }

  #openLease(scratchId, epoch) {
    return this.leaseEvents.find(
      (e) => e.scratchId === scratchId && e.epoch === epoch && e.end === null
    );
  }

  recordAttach(scratchId, podId, epoch, dirId) {
    const open = this.attachEvents.filter((e) => e.scratchId === scratchId && e.end === null);
    if (open.length > 0) {
      this.fail('INV_DOUBLE_MOUNT', `${scratchId} attached twice concurrently`);
    }
    this.attachEvents.push({ scratchId, podId, epoch, dirId, start: null, end: null });
  }

  recordDetach(scratchId, podId, t) {
    const event = this.attachEvents.find(
      (e) => e.scratchId === scratchId && e.podId === podId && e.end === null
    );
    if (event) event.end = t;
  }

  recordCommit(scratchId, gen, epoch) {
    this.commits.push({ scratchId, gen, epoch, t: null });
  }

  recordPrune(scratchId, gen) {
    this.commits.push({ scratchId, gen, pruned: true, t: null });
  }

  recordSealed(scratchId, gen, epoch) {
    const prior = this.seals.filter((s) => s.scratchId === scratchId && s.gen === gen);
    if (prior.some((s) => s.epoch !== epoch)) {
      this.fail('INV_GEN_MIX', `generation ${gen} sealed by different epochs`);
    }
    this.seals.push({ scratchId, gen, epoch, t: null });
  }

  recordRecover(podId, gen, bytesMB) {
    this.recoveries.push({ podId, gen, bytesMB, t: null });
  }

  recordDrainStart(pod) {
    this.drains.push({
      podId: pod.podId,
      scratchId: pod.scratchId,
      start: pod.drainStart,
      end: null,
      ready: null
    });
  }

  recordDrainEnd(pod) {
    const drain = this.drains.find((d) => d.podId === pod.podId && d.end === null);
    if (drain) drain.end = pod.clock.now;
  }

  recordReady(pod) {
    this.readyEvents.push({ podId: pod.podId, scratchId: pod.scratchId, t: pod.clock.now });
    const drain = [...this.drains]
      .reverse()
      .find((d) => d.scratchId === pod.scratchId && d.ready === null);
    if (drain) drain.ready = pod.clock.now;
  }

  recordFencedCommit(pod, code) {
    this.fencedCommits.push({ podId: pod.podId, code, t: pod.clock.now });
  }

  recordHeartbeatLoss(pod) {
    this.heartbeatLosses.push({ podId: pod.podId, t: pod.clock.now });
  }

  recordTombstone(scratchId, dirId, t) {
    this.tombstones.push({ scratchId, dirId, t });
  }

  recordHardDelete(scratchId, dirId, t) {
    this.hardDeletes.push({ scratchId, dirId, t });
  }

  recordKill(pod) {
    this.kills.push({ podId: pod.podId, t: pod.clock.now });
  }

  sampleWatermark(coordinator) {
    this.watermarks.push({ t: coordinator.clock.now, ...coordinator.memoryWatermark() });
  }

  checkInvariants(coordinator, disks) {
    this.#checkSingleAttachment(coordinator);
    this.#checkCheckpointChain(coordinator);
    this.#checkGcSafety(coordinator, disks);
    this.#checkWaiterCap(coordinator);
    this.#checkCheckpointCap(coordinator);
  }

  #checkSingleAttachment(coordinator) {
    const seen = new Map();
    for (const [scratchId, att] of coordinator.attachments) {
      if (seen.has(scratchId)) {
        this.fail('INV_DOUBLE_MOUNT', `double attachment for ${scratchId}`);
      }
      seen.set(scratchId, att);
    }
  }

  #checkCheckpointChain(coordinator) {
    for (const [scratchId, list] of coordinator.checkpoints) {
      const gens = list.map((e) => e.gen);
      if (new Set(gens).size !== gens.length) {
        this.fail('INV_GEN_MIX', `duplicate generation for ${scratchId}`);
      }
      for (const entry of list) {
        const sealed = this.seals.some(
          (s) => s.scratchId === scratchId && s.gen === entry.gen && s.epoch === entry.epoch
        );
        if (!sealed) {
          this.fail('INV_UNSEALED_COMMIT', `committed gen ${entry.gen} was never sealed by owner epoch`);
        }
      }
    }
  }

  #checkGcSafety(coordinator, disks) {
    for (const deletion of this.hardDeletes) {
      if (coordinator.referenceCount(deletion.scratchId) > 0) {
        this.fail('INV_GC_LIVE_REF', `deleted ${deletion.dirId} while references exist`);
      }
      const list = coordinator.checkpoints.get(deletion.scratchId) || [];
      if (list.length > 0) {
        this.fail('INV_GC_CHECKPOINT', `deleted ${deletion.dirId} retaining committed checkpoints`);
      }
    }
    for (const tomb of this.tombstones) {
      const disk = disks.find((d) => d.dirs.has(tomb.dirId));
      const dir = disk?.dirs.get(tomb.dirId);
      if (dir && dir.deletedAt !== null && dir.deletedAt - tomb.t < this.config.rpc.graceMs) {
        this.fail('INV_GC_GRACE', `dir ${tomb.dirId} hard-deleted before grace window`);
      }
    }
  }

  #checkWaiterCap(coordinator) {
    for (const [scratchId, queue] of coordinator.waiters) {
      if (queue.length > this.config.bounds.maxWaitersPerScratch) {
        this.fail('INV_WAITER_CAP', `waiter cap exceeded for ${scratchId}`);
      }
    }
  }

  #checkCheckpointCap(coordinator) {
    for (const [scratchId, list] of coordinator.checkpoints) {
      if (list.length > this.config.bounds.maxRetainedGens) {
        this.fail('INV_META_CAP', `checkpoint metadata cap exceeded for ${scratchId}`);
      }
    }
  }

  checkDrainBudget() {
    for (const drain of this.drains) {
      if (drain.ready === null) continue;
      const elapsed = drain.ready - drain.start;
      if (elapsed > this.config.perf.maxDrainRecoverMs) {
        this.fail(
          'BUDGET_DRAIN_TIME',
          `drain+recover took ${elapsed}ms > ${this.config.perf.maxDrainRecoverMs}ms`
        );
      }
    }
  }

  checkRecoveryCompleteness(coordinator, cluster) {
    for (const [scratchId, list] of coordinator.checkpoints) {
      for (const meta of list) {
        const disk = cluster.nodes.get(meta.nodeId)?.disk;
        const dir = disk?.dirs.get(meta.dirId);
        if (!dir || dir.deletedAt !== null) continue;
        const generation = dir.generations.get(meta.gen);
        if (!generation || generation.state !== 'sealed' || generation.checksum !== meta.checksum) {
          this.fail('INV_CONFIRMED_LOSS', `confirmed checkpoint ${scratchId}#${meta.gen} not intact`);
        }
      }
    }
  }

  checkIoBudget(baseline, protocol) {
    const ratio = protocol.throughputMBps / baseline.throughputMBps;
    const p99Ratio = protocol.p99Ms / baseline.p99Ms;
    return {
      throughputRatio: ratio,
      p99Ratio,
      throughputOk: ratio >= this.config.perf.minThroughputRatio,
      p99Ok: p99Ratio <= this.config.perf.maxP99Ratio,
      baseline,
      protocol
    };
  }

  static summarizeIo(stats) {
    const dataWrites = stats.filter((s) => s.kind === 'data');
    const bytes = dataWrites.reduce((sum, s) => sum + s.bytesMB, 0);
    const wall = dataWrites.reduce((sum, s) => sum + s.latencyMs, 0);
    return {
      samples: dataWrites.length,
      throughputMBps: wall > 0 ? (bytes / wall) * 1000 : 0,
      p99Ms: percentile(dataWrites.map((s) => s.latencyMs), 99),
      avgMs: dataWrites.length ? wall / dataWrites.length : 0
    };
  }
}
