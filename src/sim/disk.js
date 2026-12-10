import { SimError } from './clock.js';

let dirSeq = 0;

export class NodeDisk {
  constructor(nodeId, clock, config, cluster = null) {
    this.nodeId = nodeId;
    this.clock = clock;
    this.config = config;
    this.cluster = cluster;
    this.dirs = new Map();
    this.ioStats = [];
    this.rejectedWrites = [];
  }

  createDir(scratchId) {
    const id = `d${++dirSeq}`;
    this.dirs.set(id, {
      dirId: id,
      scratchId,
      nodeId: this.nodeId,
      fenceEpoch: 0,
      ownerPodId: null,
      generations: new Map(),
      tombstonedAt: null,
      deletedAt: null,
      bytes: 0
    });
    if (this.cluster) this.cluster.registerDir(id, this.nodeId);
    return id;
  }

  getDir(dirId) {
    const dir = this.dirs.get(dirId);
    if (!dir || dir.deletedAt !== null) {
      throw new SimError('DIR_GONE', `scratch dir ${dirId} missing or deleted`);
    }
    return dir;
  }

  #latency(bytesMB) {
    const { mbPerSec, jitter } = this.config.disk;
    const factor = 1 + (Math.random() * 2 - 1) * jitter;
    return (bytesMB / mbPerSec) * 1000 * factor;
  }

  #record(bytesMB, latencyMs, kind) {
    this.ioStats.push({ t: this.clock.now, bytesMB, latencyMs, kind });
  }

  *rawWrite(bytesMB, kind = 'data') {
    const latency = this.#latency(bytesMB);
    yield this.clock.sleep(latency);
    this.#record(bytesMB, latency, kind);
    return latency;
  }

  compareAndSwapFence(dirId, expectedEpoch, nextEpoch, podId) {
    const dir = this.getDir(dirId);
    if (dir.fenceEpoch !== expectedEpoch) {
      return { ok: false, currentEpoch: dir.fenceEpoch };
    }
    dir.fenceEpoch = nextEpoch;
    dir.ownerPodId = podId;
    return { ok: true, currentEpoch: nextEpoch };
  }

  startGeneration(dirId, epoch, gen) {
    const dir = this.getDir(dirId);
    if (epoch !== dir.fenceEpoch) {
      this.rejectedWrites.push({ t: this.clock.now, scratchId: dir.scratchId, gen, reason: 'FENCE_STALE' });
      throw new SimError('FENCE_STALE', `stale epoch ${epoch}, current ${dir.fenceEpoch}`);
    }
    if (dir.generations.has(gen)) {
      throw new SimError('GEN_EXISTS', `generation ${gen} already exists`);
    }
    dir.generations.set(gen, {
      gen,
      epoch,
      state: 'open',
      chunks: [],
      bytesMB: 0,
      sealedAt: null,
      checksum: null
    });
  }

  *writeChunk(dirId, epoch, gen, chunkMB) {
    const dir = this.getDir(dirId);
    const generation = dir.generations.get(gen);
    if (!generation || generation.state !== 'open') {
      throw new SimError('GEN_BAD_STATE', `generation ${gen} not open`);
    }
    if (generation.epoch !== epoch || dir.fenceEpoch !== epoch) {
      this.rejectedWrites.push({ t: this.clock.now, scratchId: dir.scratchId, gen, reason: 'FENCE_STALE' });
      throw new SimError('FENCE_STALE', 'write rejected by disk fence');
    }
    const latency = yield* this.rawWrite(chunkMB, 'data');
    generation.chunks.push({ index: generation.chunks.length, mb: chunkMB });
    generation.bytesMB += chunkMB;
    dir.bytes += chunkMB;
    return latency;
  }

  *digest(dirId, gen) {
    const generation = this.getDir(dirId).generations.get(gen);
    const effectiveMB = generation.bytesMB * (1 - this.config.digest.overlap);
    const latency = (effectiveMB / this.config.digest.mbPerSec) * 1000;
    yield this.clock.sleep(latency);
    this.#record(0, latency, 'digest');
    return `sha-${gen}-${generation.bytesMB}`;
  }

  sealGeneration(dirId, epoch, gen, checksum) {
    const dir = this.getDir(dirId);
    const generation = dir.generations.get(gen);
    if (generation.epoch !== epoch || dir.fenceEpoch !== epoch) {
      throw new SimError('FENCE_STALE', 'seal rejected by disk fence');
    }
    generation.state = 'sealed';
    generation.sealedAt = this.clock.now;
    generation.checksum = checksum;
    return generation;
  }

  listSealed(dirId) {
    return [...this.getDir(dirId).generations.values()]
      .filter((g) => g.state === 'sealed')
      .sort((a, b) => b.gen - a.gen);
  }

  readGeneration(dirId, gen, expectedChecksum) {
    const generation = this.getDir(dirId).generations.get(gen);
    if (!generation || generation.state !== 'sealed') {
      throw new SimError('GEN_INCOMPLETE', `generation ${gen} missing or not sealed`);
    }
    if (generation.checksum !== expectedChecksum) {
      throw new SimError('CHECKSUM_MISMATCH', `generation ${gen} checksum mismatch`);
    }
    return generation;
  }

  deleteGeneration(dirId, gen) {
    const dir = this.getDir(dirId);
    const generation = dir.generations.get(gen);
    if (!generation) return;
    dir.bytes -= generation.bytesMB;
    dir.generations.delete(gen);
  }

  tombstone(dirId) {
    this.getDir(dirId).tombstonedAt = this.clock.now;
  }

  hardDelete(dirId) {
    const dir = this.getDir(dirId);
    dir.deletedAt = this.clock.now;
  }
}

export class Cluster {
  constructor(clock, config) {
    this.clock = clock;
    this.config = config;
    this.nodes = new Map();
    this.dirOwners = new Map();
  }

  addNode(nodeId) {
    const disk = new NodeDisk(nodeId, this.clock, this.config, this);
    this.nodes.set(nodeId, { nodeId, disk, agent: null });
    return disk;
  }

  getDisk(nodeId) {
    return this.nodes.get(nodeId).disk;
  }

  registerDir(dirId, nodeId) {
    this.dirOwners.set(dirId, nodeId);
  }

  diskOfDir(dirId) {
    const nodeId = this.dirOwners.get(dirId);
    if (!nodeId) throw new SimError('DIR_UNREGISTERED', `no owner for dir ${dirId}`);
    return this.getDisk(nodeId);
  }

  *migrateDir(dirId, targetNodeId, bytesMB) {
    const sourceDisk = this.diskOfDir(dirId);
    const source = sourceDisk.getDir(dirId);
    const targetDisk = this.getDisk(targetNodeId);
    const copyLatency = (bytesMB / this.config.disk.migrateMBPerSec) * 1000;
    yield this.clock.sleep(copyLatency);
    const newDirId = targetDisk.createDir(source.scratchId);
    const target = targetDisk.getDir(newDirId);
    for (const [gen, generation] of source.generations) {
      target.generations.set(gen, {
        ...generation,
        chunks: generation.chunks.map((c) => ({ ...c }))
      });
    }
    target.bytes = source.bytes;
    target.fenceEpoch = 0;
    target.ownerPodId = null;
    this.registerDir(newDirId, targetNodeId);
    return { newDirId, copyLatency };
  }
}
