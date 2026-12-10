export class SimError extends Error {
  constructor(code, message) {
    super(message);
    this.name = 'SimError';
    this.code = code;
  }
}

export class Clock {
  constructor() {
    this.heap = [];
    this.now = 0;
    this.seq = 0;
    this.errors = [];
    this.horizon = null;
    this.waitId = 0;
    this.waiters = new Map();
  }

  at(time, fn) {
    const event = { time, seq: this.seq++, fn };
    const h = this.heap;
    h.push(event);
    let i = h.length - 1;
    while (i > 0) {
      const parent = (i - 1) >> 1;
      if (this.#less(h[parent], h[i])) break;
      [h[parent], h[i]] = [h[i], h[parent]];
      i = parent;
    }
  }

  after(ms, fn) {
    this.at(this.now + ms, fn);
  }

  sleep(ms) {
    return { __sleep: Math.max(0, ms) };
  }

  wait() {
    const id = ++this.waitId;
    return { __wait: id };
  }

  #resume(generator, eventTime) {
    this.at(eventTime, () => this.#drive(generator, eventTime));
  }

  park(waitId, generator) {
    this.waiters.set(waitId, generator);
  }

  wake(waitId) {
    const generator = this.waiters.get(waitId);
    if (!generator) return false;
    this.waiters.delete(waitId);
    this.#resume(generator, this.now);
    return true;
  }

  #less(a, b) {
    return a.time < b.time || (a.time === b.time && a.seq < b.seq);
  }

  #pop() {
    const h = this.heap;
    const top = h[0];
    const last = h.pop();
    if (h.length > 0) {
      h[0] = last;
      let i = 0;
      for (;;) {
        const left = i * 2 + 1;
        const right = left + 1;
        let smallest = i;
        if (left < h.length && this.#less(h[left], h[smallest])) smallest = left;
        if (right < h.length && this.#less(h[right], h[smallest])) smallest = right;
        if (smallest === i) break;
        [h[smallest], h[i]] = [h[i], h[smallest]];
        i = smallest;
      }
    }
    return top;
  }

  #drive(generator, eventTime) {
    let next = generator.next();
    while (!next.done) {
      const yielded = next.value;
      if (yielded && typeof yielded === 'object' && '__sleep' in yielded) {
        this.at(eventTime + yielded.__sleep, () => this.#drive(generator, eventTime + yielded.__sleep));
        return;
      }
      if (yielded && typeof yielded === 'object' && '__wait' in yielded) {
        this.park(yielded.__wait, generator);
        return;
      }
      next = generator.next(yielded);
    }
  }

  run(until = this.horizon ?? Infinity) {
    const limit = until;
    while (this.heap.length > 0) {
      const event = this.heap[0];
      if (event.time > limit) break;
      this.#pop();
      this.now = event.time;
      try {
        const returned = event.fn();
        if (returned && typeof returned.next === 'function' && typeof returned.throw === 'function') {
          this.#drive(returned, event.time);
        }
      } catch (err) {
        this.errors.push(err);
      }
    }
  }

  get pending() {
    return this.heap.length;
  }
}

export function mulberry32(seed) {
  let a = seed >>> 0;
  return function rand() {
    a |= 0;
    a = (a + 0x6d2b79f5) | 0;
    let t = Math.imul(a ^ (a >>> 15), 1 | a);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

export function percentile(samples, p) {
  if (samples.length === 0) return 0;
  const sorted = [...samples].sort((a, b) => a - b);
  const rank = Math.min(sorted.length - 1, Math.ceil((p / 100) * sorted.length) - 1);
  return sorted[rank];
}
