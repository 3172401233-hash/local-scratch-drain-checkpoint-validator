import { ALL_SCENARIOS } from './src/sim/scenarios.js';
import { DEFAULT_CONFIG } from './src/config.js';

const report = [];
let failures = 0;
let baselineIo = null;
let protocolIo = null;

for (const scenario of ALL_SCENARIOS) {
  const entry = { name: null, status: 'PASS', details: {}, errors: [] };
  try {
    const outcome = collect(scenario());
    entry.name = outcome.name;
    const { world, result } = outcome;
    if (world.clock.errors.length > 0) {
      entry.status = 'FAIL';
      entry.errors = world.clock.errors.map((e) => `${e.code}: ${e.message}`);
    }
    world.tracker.checkInvariants(world.coordinator, world.allDisks);
    world.tracker.checkRecoveryCompleteness(world.coordinator, world.cluster);
    world.tracker.checkDrainBudget();
    entry.details = result;
    entry.watermark = world.coordinator.memoryWatermark();
    entry.violations = world.tracker.violations;
    entry.drains = world.tracker.drains
      .filter((d) => d.ready !== null)
      .map((d) => d.ready - d.start);
    if (entry.violations.length > 0) entry.status = 'FAIL';
    if (outcome.name === 'S01_baseline_io') baselineIo = result;
    if (outcome.name === 'S02_protocol_io') protocolIo = result;
  } catch (err) {
    entry.status = 'FAIL';
    entry.errors.push(`${err.code || 'ERROR'}: ${err.message}`);
  }
  if (entry.status === 'FAIL') failures += 1;
  report.push(entry);
}

function collect(generator) {
  let next = generator.next();
  while (!next.done) next = generator.next(next.value);
  return next.value;
}

const ioBudget = baselineIo && protocolIo
  ? checkIoBudget(baselineIo, protocolIo)
  : null;

printReport(report, ioBudget, failures);
process.exit(failures === 0 ? 0 : 1);

function checkIoBudget(baseline, protocol) {
  const ratio = protocol.throughputMBps / baseline.throughputMBps;
  const p99Ratio = protocol.p99Ms / baseline.p99Ms;
  return {
    throughputRatio: ratio,
    p99Ratio,
    throughputOk: ratio >= DEFAULT_CONFIG.perf.minThroughputRatio,
    p99Ok: p99Ratio <= DEFAULT_CONFIG.perf.maxP99Ratio,
    baseline,
    protocol
  };
}

function printReport(entries, io, failures) {
  console.log('='.repeat(78));
  console.log(' Local Scratch Drain / Checkpoint Protocol Validator');
  console.log('='.repeat(78));
  for (const entry of entries) {
    console.log(`\n[${entry.status}] ${entry.name}`);
    console.log(`  result     : ${JSON.stringify(entry.details)}`);
    if (entry.drains?.length) {
      console.log(`  drain+recover ms: ${JSON.stringify(entry.drains)} (budget 30000)`);
    }
    if (entry.watermark) {
      console.log(`  mem watermark : ${JSON.stringify(entry.watermark)}`);
    }
    for (const err of entry.errors) console.log(`  ERROR      : ${err}`);
    for (const v of entry.violations || []) console.log(`  VIOLATION  : ${v.code} ${v.message}`);
  }

  console.log('\n' + '-'.repeat(78));
  console.log(' Performance budget');
  console.log('-'.repeat(78));
  if (io) {
    console.log(`  throughput ratio : ${io.throughputRatio.toFixed(3)} (min 0.75) ${io.throughputOk ? 'OK' : 'FAIL'}`);
    console.log(`  p99 latency ratio: ${io.p99Ratio.toFixed(3)} (max 1.20)  ${io.p99Ok ? 'OK' : 'FAIL'}`);
    console.log(`  baseline ${JSON.stringify(io.baseline)}`);
    console.log(`  protocol ${JSON.stringify(io.protocol)}`);
    if (!io.throughputOk || !io.p99Ok) failures += 1;
  }

  const maxMark = aggregateWatermarks(entries);
  console.log('\n' + '-'.repeat(78));
  console.log(' Bounded state (measured maxima vs analytic bounds)');
  console.log('-'.repeat(78));
  const s = 12;
  const bounds = {
    leaseRows: `<= S (S=${s})`,
    dirSeenRows: `<= S * (R+1) = ${s * 4}`,
    attachmentRows: `<= S = ${s}`,
    checkpointRows: `<= S * R = ${s * 3}`,
    waiterRows: `<= S * W = ${s * 8}`
  };
  for (const [key, value] of Object.entries(maxMark)) {
    console.log(`  ${key.padEnd(16)} measured=${String(value).padStart(4)}  bound ${bounds[key]}`);
  }

  console.log('\n' + '='.repeat(78));
  console.log(failures === 0 ? ' ALL CHECKS PASSED' : ` ${failures} SCENARIO(S) FAILED`);
  console.log('='.repeat(78));
}

function aggregateWatermarks(entries) {
  const max = {
    leaseRows: 0,
    dirSeenRows: 0,
    attachmentRows: 0,
    checkpointRows: 0,
    waiterRows: 0
  };
  for (const entry of entries) {
    if (!entry.watermark) continue;
    for (const key of Object.keys(max)) {
      max[key] = Math.max(max[key], entry.watermark[key] ?? 0);
    }
  }
  return max;
}
