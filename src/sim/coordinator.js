import { SimError } from './clock.js';

export class Coordinator {
  constructor(clock, config, tracker, diskLookup = null) {
    this.clock = clock;
    this.config = config;
    this.tracker = tracker;
    this.diskLookup = diskLookup;
    this.leases = new Map();
    this.attachments = new Map();
    this.checkpoints = new Map();
    this.waiters = new Map();
    this.gcRuns = [];
    this.deniedAttach = [];
  }

  ensureScratch(scratchId) {
    if (!this.leases.has(scratchId)) {
      this.leases.set(scratchId, {
        scratchId,
        epoch: 0,
        active: null,
        dirSeen: new Map(),
        lastSeenDirId: null
      });
      this.checkpoints.set(scratchId, []);
      this.waiters.set(scratchId, []);
    }
  }

  noteDir(scratchId, dirId) {
    this.ensureScratch(scratchId);
    const lease = this.leases.get(scratchId);
    lease.lastSeenDirId = dirId;
  }

  *acquireLease(scratchId, podId, dirId) {
    this.ensureScratch(scratchId);
    const lease = this.leases.get(scratchId);
    if (lease.active) {
      if (lease.active.podId === podId) {
        return { epoch: lease.active.epoch, fenceEpoch: lease.epoch, duplicate: true };
      }
      if (this.clock.now < lease.active.expiresAt) {
        throw new SimError('LEASE_HELD', `lease for ${scratchId} still valid`);
      }
      this.#expire(scratchId);
    }
    lease.epoch += 1;
    const epoch = lease.epoch;
    lease.active = {
      podId,
      dirId,
      epoch,
      acquiredAt: this.clock.now,
      expiresAt: this.clock.now + this.config.lease.ttlMs
    };
    lease.dirSeen.set(dirId, this.clock.now);
    const retain = this.config.bounds.maxRetainedGens + 1;
    if (lease.dirSeen.size > retain) {
      const oldestKey = lease.dirSeen.keys().next().value;
      lease.dirSeen.delete(oldestKey);
    }
    lease.lastSeenDirId = dirId;
    this.tracker.recordLease(scratchId, epoch, podId);
    yield this.clock.sleep(this.config.rpc.walMs);
    return { epoch, fenceEpoch: epoch, duplicate: false };
  }

  #expire(scratchId) {
    const lease = this.leases.get(scratchId);
    if (!lease.active) return;
    this.tracker.recordExpire(scratchId, lease.active.epoch, this.clock.now);
    lease.active = null;
  }

  heartbeat(scratchId, epoch) {
    const lease = this.leases.get(scratchId);
    if (!lease || !lease.active || lease.active.epoch !== epoch) {
      return { ok: false, reason: 'FENCED' };
    }
    if (this.clock.now >= lease.active.expiresAt) {
      this.#expire(scratchId);
      return { ok: false, reason: 'EXPIRED' };
    }
    lease.active.expiresAt = Math.max(
      lease.active.expiresAt,
      this.clock.now + this.config.lease.ttlMs
    );
    return { ok: true, expiresAt: lease.active.expiresAt };
  }

  revokeLease(scratchId, epoch) {
    const lease = this.leases.get(scratchId);
    if (!lease) return { ok: false, reason: 'UNKNOWN_SCRATCH' };
    if (lease.active && lease.active.epoch === epoch) {
      lease.active = null;
      this.tracker.recordRevoke(scratchId, epoch, this.clock.now);
      return { ok: true };
    }
    if (lease.epoch >= epoch) {
      return { ok: true, alreadyFenced: true };
    }
    return { ok: false, reason: 'STALE_EPOCH' };
  }

  *attach(scratchId, podId, epoch, dirId) {
    this.ensureScratch(scratchId);
    const current = this.attachments.get(scratchId);
    if (current) {
      if (current.podId === podId && current.epoch === epoch) {
        return { ...current, duplicate: true };
      }
      this.deniedAttach.push({ t: this.clock.now, scratchId, podId, reason: 'ALREADY_ATTACHED' });
      throw new SimError('ATTACH_CONFLICT', `${scratchId} already attached to ${current.podId}`);
    }
    const lease = this.leases.get(scratchId);
    if (!lease || lease.epoch !== epoch || lease.active?.podId !== podId) {
      this.deniedAttach.push({ t: this.clock.now, scratchId, podId, reason: 'NO_VALID_LEASE' });
      throw new SimError('ATTACH_NO_LEASE', `no valid lease for pod ${podId}`);
    }
    yield this.clock.sleep(this.config.drain.attachMs);
    const record = {
      scratchId,
      podId,
      epoch,
      dirId,
      attachedAt: this.clock.now,
      detachedAt: null
    };
    this.attachments.set(scratchId, record);
    this.tracker.recordAttach(scratchId, podId, epoch, dirId);
    return { ...record, duplicate: false };
  }

  detach(scratchId, podId) {
    const current = this.attachments.get(scratchId);
    if (!current || current.podId !== podId) return { ok: false };
    current.detachedAt = this.clock.now;
    this.attachments.delete(scratchId);
    this.tracker.recordDetach(scratchId, podId, this.clock.now);
    this.#drainWaiters(scratchId);
    return { ok: true };
  }

  #drainWaiters(scratchId) {
    const queue = this.waiters.get(scratchId);
    while (queue.length > 0) {
      const waiter = queue.shift();
      this.clock.wake(waiter.waitId);
    }
  }

  *waitForAttach(scratchId, podId) {
    this.ensureScratch(scratchId);
    const queue = this.waiters.get(scratchId);
    if (queue.length >= this.config.bounds.maxWaitersPerScratch) {
      throw new SimError('WAITER_CAP', `waiter queue cap reached for ${scratchId}`);
    }
    if (!this.attachments.has(scratchId)) return;
    const waiter = { podId, enqueuedAt: this.clock.now, waitId: null };
    queue.push(waiter);
    const handle = yield this.clock.wait();
    waiter.waitId = handle.__wait;
  }

  *commitCheckpoint(scratchId, epoch, entry) {
    const lease = this.leases.get(scratchId);
    if (!lease || lease.epoch !== epoch || lease.active?.epoch !== epoch) {
      throw new SimError('COMMIT_FENCED', `epoch ${epoch} cannot commit to ${scratchId}`);
    }
    const list = this.checkpoints.get(scratchId);
    if (list.some((e) => e.gen === entry.gen)) {
      throw new SimError('DUP_GEN', `generation ${entry.gen} already committed`);
    }
    yield this.clock.sleep(this.config.rpc.walMs);
    list.push({ ...entry, committedAt: this.clock.now, epoch });
    list.sort((a, b) => b.gen - a.gen);
    while (list.length > this.config.bounds.maxRetainedGens) {
      const stale = list.pop();
      const disk = this.diskLookup?.(stale.nodeId);
      disk?.deleteGeneration(stale.dirId, stale.gen);
      this.tracker.recordPrune(scratchId, stale.gen);
    }
    this.tracker.recordCommit(scratchId, entry.gen, epoch);
    return list[0];
  }

  latestCheckpoint(scratchId) {
    const list = this.checkpoints.get(scratchId) || [];
    return list[0] || null;
  }

  referenceCount(scratchId) {
    const refs = new Map();
    const add = (reason, key) => refs.set(`${reason}:${key}`, true);
    const lease = this.leases.get(scratchId);
    if (lease?.active) add('lease', lease.active.epoch);
    if (this.attachments.has(scratchId)) add('attachment', this.attachments.get(scratchId).podId);
    if ((this.waiters.get(scratchId) || []).length > 0) add('waiters', scratchId);
    const list = this.checkpoints.get(scratchId) || [];
    list.slice(0, this.config.bounds.maxRetainedGens).forEach((e) => add('checkpoint', e.gen));
    if (lease?.lastSeenDirId && this.#withinGrace(lease.lastSeenDirId, scratchId)) {
      add('recent-directory', lease.lastSeenDirId);
    }
    return refs.size;
  }

  #withinGrace(dirId, scratchId) {
    const lease = this.leases.get(scratchId);
    const seenAt = lease.dirSeen.get(dirId);
    return seenAt !== undefined && this.clock.now - seenAt < this.config.rpc.graceMs;
  }

  gcTick(allDisks) {
    const reclaimable = [];
    for (const [scratchId, lease] of this.leases) {
      const dirId = lease.lastSeenDirId;
      if (!dirId) continue;
      if (this.referenceCount(scratchId) > 0) continue;
      const latestSeen = Math.max(...lease.dirSeen.values());
      if (this.clock.now - latestSeen < this.config.rpc.graceMs) continue;
      reclaimable.push({ scratchId, dirId });
    }
    for (const item of reclaimable) {
      const disk = allDisks.find((d) => d.dirs.has(item.dirId));
      if (!disk) continue;
      const dir = disk.getDir(item.dirId);
      if (dir.tombstonedAt === null) {
        disk.tombstone(item.dirId);
        this.tracker.recordTombstone(item.scratchId, item.dirId, this.clock.now);
      } else if (this.clock.now - dir.tombstonedAt >= this.config.rpc.graceMs) {
        disk.hardDelete(item.dirId);
        this.tracker.recordHardDelete(item.scratchId, item.dirId, this.clock.now);
        this.gcRuns.push({ t: this.clock.now, ...item });
      }
    }
    return reclaimable;
  }

  startGcLoop(allDisks) {
    const tick = () => {
      this.gcTick(allDisks);
      this.clock.after(this.config.rpc.gcTickMs, tick);
    };
    this.clock.after(this.config.rpc.gcTickMs, tick);
  }

  memoryWatermark() {
    let leaseRows = 0;
    let dirSeenRows = 0;
    for (const lease of this.leases.values()) {
      leaseRows += 1;
      dirSeenRows += lease.dirSeen.size;
    }
    let checkpointRows = 0;
    for (const list of this.checkpoints.values()) checkpointRows += list.length;
    let waiters = 0;
    for (const queue of this.waiters.values()) waiters += queue.length;
    return {
      leaseRows,
      dirSeenRows,
      attachmentRows: this.attachments.size,
      checkpointRows,
      waiterRows: waiters
    };
  }
}
