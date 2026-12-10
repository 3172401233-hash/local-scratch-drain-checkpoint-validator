import { SimError } from './clock.js';

let podSeq = 0;

export class Pod {
  constructor({ scratchId, cluster, agents, coordinator, clock, config, tracker, rogue = false }) {
    this.podId = `pod-${++podSeq}`;
    this.scratchId = scratchId;
    this.cluster = cluster;
    this.agents = agents;
    this.coordinator = coordinator;
    this.clock = clock;
    this.config = config;
    this.tracker = tracker;
    this.rogue = rogue;
    this.partitioned = false;
    this.nodeId = null;
    this.disk = null;
    this.agent = null;
    this.dirId = null;
    this.epoch = null;
    this.gen = 0;
    this.state = 'created';
    this.heartbeatTimer = null;
    this.checkpointTimer = null;
    this.alive = true;
    this.recoveredFrom = null;
    this.drainStart = null;
    this.readyAt = null;
    this.checkpointLatencies = [];
    this.failedCommits = [];
  }

  *start(nodeId, dirId = null, waitForDetach = true) {
    this.state = 'starting';
    this.nodeId = nodeId;
    this.agent = this.agents.get(nodeId);
    if (dirId) {
      this.disk = this.cluster.diskOfDir(dirId);
      if (this.disk.nodeId !== nodeId) {
        throw new SimError('DIR_WRONG_NODE', `dir ${dirId} lives on ${this.disk.nodeId}, not ${nodeId}`);
      }
    } else {
      this.disk = this.cluster.getDisk(nodeId);
      dirId = this.disk.createDir(this.scratchId);
    }
    this.dirId = dirId;
    this.coordinator.noteDir(this.scratchId, this.dirId);

    if (waitForDetach) yield* this.coordinator.waitForAttach(this.scratchId, this.podId);

    const lease = yield* this.coordinator.acquireLease(this.scratchId, this.podId, this.dirId);
    this.epoch = lease.epoch;

    const attach = yield* this.coordinator.attach(this.scratchId, this.podId, this.epoch, this.dirId);
    if (!attach.duplicate) {
      const currentEpoch = this.disk.getDir(this.dirId).fenceEpoch;
      const cas = this.disk.compareAndSwapFence(this.dirId, currentEpoch, this.epoch, this.podId);
      if (!cas.ok) {
        throw new SimError('CAS_LOST', `disk fence CAS failed: expected ${currentEpoch}, got ${cas.currentEpoch}`);
      }
      yield this.clock.sleep(this.config.drain.fenceCasMs);
    }
    this.agent.installGate(this.scratchId, this.epoch, this.podId);

    yield* this.#recover();
    this.state = 'running';
    this.readyAt = this.clock.now;
    this.tracker.recordReady(this);
    this.#scheduleHeartbeat();
    this.#scheduleCheckpoint();
  }

  *#recover() {
    yield this.clock.sleep(this.config.drain.metaFetchMs);
    const meta = this.coordinator.latestCheckpoint(this.scratchId);
    if (!meta) {
      this.tracker.recordRecover(this.podId, null, 0);
      return;
    }
    this.disk.readGeneration(this.dirId, meta.gen, meta.checksum);
    const sealed = this.disk.listSealed(this.dirId);
    const complete = sealed.some((g) => g.gen === meta.gen);
    if (!complete) {
      throw new SimError('INCOMPLETE_GEN', `recovery generation ${meta.gen} is not complete`);
    }
    this.gen = meta.gen;
    this.recoveredFrom = meta.gen;
    this.tracker.recordRecover(this.podId, meta.gen, meta.bytesMB);
  }

  #scheduleHeartbeat() {
    const self = this;
    const beat = function* () {
      if (!self.alive || self.state === 'terminated') return;
      if (self.partitioned) {
        self.heartbeatTimer = self.clock.after(self.config.lease.heartbeatMs, beat);
        return;
      }
      const res = self.coordinator.heartbeat(self.scratchId, self.epoch);
      if (!res.ok && self.state !== 'draining') {
        self.tracker.recordHeartbeatLoss(self);
        self.alive = false;
        return;
      }
      self.heartbeatTimer = self.clock.after(self.config.lease.heartbeatMs, beat);
    };
    this.heartbeatTimer = this.clock.after(this.config.lease.heartbeatMs, beat);
  }

  #scheduleCheckpoint() {
    const self = this;
    const firstDelay = this.checkpointLatencies.length === 0 && this.recoveredFrom === null
      ? Math.min(500, this.config.checkpoint.intervalMs)
      : this.config.checkpoint.intervalMs;
    const run = function* () {
      if (!self.alive || self.state === 'terminated') return;
      try {
        yield* self.checkpoint();
      } catch (err) {
        self.failedCommits.push({ t: self.clock.now, code: err.code });
        self.tracker.recordFencedCommit(self, err.code);
      }
      if (self.alive && self.state !== 'terminated') {
        self.checkpointTimer = self.clock.after(self.config.checkpoint.intervalMs, run);
      }
    };
    this.checkpointTimer = this.clock.after(firstDelay, run);
  }

  *checkpoint() {
    const start = this.clock.now;
    const gen = ++this.gen;
    if (!this.agent.allowWrite(this.scratchId, this.epoch, this.podId)) {
      this.gen -= 1;
      throw new SimError('LOCAL_GATE', 'node agent write gate closed');
    }
    this.disk.startGeneration(this.dirId, this.epoch, gen);
    const total = this.config.checkpoint.sizeMB;
    const chunk = this.config.disk.chunkMB;
    for (let written = 0; written < total; written += chunk) {
      yield* this.disk.writeChunk(this.dirId, this.epoch, gen, Math.min(chunk, total - written));
      if (!this.alive && !this.rogue) {
        this.gen -= 1;
        throw new SimError('POD_TERMINATED', 'checkpoint interrupted by drain');
      }
    }
    const checksum = yield* this.disk.digest(this.dirId, gen);
    this.disk.sealGeneration(this.dirId, this.epoch, gen, checksum);
    const entry = {
      scratchId: this.scratchId,
      gen,
      dirId: this.dirId,
      nodeId: this.nodeId,
      bytesMB: total,
      checksum
    };
    yield this.clock.sleep(this.config.rpc.commitMs);
    yield* this.coordinator.commitCheckpoint(this.scratchId, this.epoch, entry);
    this.checkpointLatencies.push(this.clock.now - start);
    this.tracker.recordSealed(this.scratchId, gen, this.epoch);
  }

  *drain(replacement) {
    this.drainStart = this.clock.now;
    this.state = 'draining';
    this.tracker.recordDrainStart(this);
    yield this.clock.sleep(this.config.drain.sigtermGraceMs);
    const revoke = yield* this.#rpc(() => this.coordinator.revokeLease(this.scratchId, this.epoch));
    yield this.agent.fence(this.scratchId, this.epoch);
    this.alive = false;
    if (replacement) replacement.drainSignalAt = this.clock.now;
    this.coordinator.detach(this.scratchId, this.podId);
    this.agent.removeGate(this.scratchId, this.epoch);
    this.state = 'terminated';
    this.tracker.recordDrainEnd(this);
    return revoke;
  }

  *#rpc(fn) {
    yield this.clock.sleep(this.config.lease.revokeRpcMs);
    return fn();
  }

  forceKill() {
    this.alive = false;
    this.state = 'terminated';
    this.coordinator.revokeLease(this.scratchId, this.epoch);
    this.coordinator.detach(this.scratchId, this.podId);
    this.agent?.removeGate(this.scratchId, this.epoch);
    this.tracker.recordKill(this);
  }
}
