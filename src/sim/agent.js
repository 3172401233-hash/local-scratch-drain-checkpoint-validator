export class NodeAgent {
  constructor(nodeId, coordinator, clock, config) {
    this.nodeId = nodeId;
    this.coordinator = coordinator;
    this.clock = clock;
    this.config = config;
    this.gates = new Map();
    this.deniedLocal = [];
  }

  installGate(scratchId, epoch, podId) {
    this.gates.set(scratchId, { epoch, podId, installedAt: this.clock.now });
  }

  *fence(scratchId, epoch) {
    yield this.clock.sleep(this.config.lease.gatePropagateMs);
    const gate = this.gates.get(scratchId);
    if (gate && gate.epoch === epoch) {
      gate.podId = null;
    }
  }

  allowWrite(scratchId, epoch, podId) {
    const gate = this.gates.get(scratchId);
    if (!gate || gate.epoch !== epoch || gate.podId !== podId) {
      this.deniedLocal.push({ t: this.clock.now, scratchId, epoch, podId });
      return false;
    }
    return true;
  }

  removeGate(scratchId, epoch) {
    const gate = this.gates.get(scratchId);
    if (gate && gate.epoch === epoch) this.gates.delete(scratchId);
  }
}
