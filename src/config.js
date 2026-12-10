export const DEFAULT_CONFIG = {
  disk: {
    mbPerSec: 500,
    jitter: 0.06,
    chunkMB: 64,
    migrateMBPerSec: 1000
  },
  checkpoint: {
    sizeMB: 2048,
    intervalMs: 10_000,
    retain: 3
  },
  lease: {
    ttlMs: 6_000,
    heartbeatMs: 2_000,
    revokeRpcMs: 100,
    gatePropagateMs: 200
  },
  drain: {
    sigtermGraceMs: 500,
    scheduleMs: 1_000,
    attachMs: 300,
    fenceCasMs: 50,
    metaFetchMs: 100
  },
  digest: {
    mbPerSec: 4096,
    overlap: 0.5
  },
  rpc: {
    commitMs: 8,
    walMs: 2,
    gcTickMs: 5_000,
    graceMs: 60_000,
    partitionExtraMs: 0
  },
  bounds: {
    maxWaitersPerScratch: 8,
    maxRetainedGens: 3
  },
  perf: {
    minThroughputRatio: 0.75,
    maxP99Ratio: 1.2,
    maxDrainRecoverMs: 30_000
  },
  fuzz: {
    scratches: 12,
    virtualRunMs: 120_000,
    seed: 20261210
  }
};
