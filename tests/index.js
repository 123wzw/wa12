require('dotenv').config();
const { getTaskQueue } = require('../src/queue/taskQueue');
const { closeRedisConnections } = require('../src/config/redis');
const { MessageSequencer } = require('../src/monitor/messageSequencer');
const { MessageBuffer } = require('../src/monitor/messageBuffer');

const { DagValidator, CycleDetectionError } = require('../src/queue/dagValidator');

async function runTests() {
  console.log('=== Running Task Queue Tests ===\n');
  
  const taskQueue = getTaskQueue();
  let passed = 0;
  let failed = 0;

  async function test(name, fn) {
    try {
      await fn();
      console.log(`✓ ${name}`);
      passed++;
    } catch (error) {
      console.log(`✗ ${name}`);
      console.log(`  Error: ${error.message}`);
      failed++;
    }
  }

  function testSync(name, fn) {
    try {
      fn();
      console.log(`✓ ${name}`);
      passed++;
    } catch (error) {
      console.log(`✗ ${name}`);
      console.log(`  Error: ${error.message}`);
      failed++;
    }
  }

  testSync('MessageSequencer - sequential numbers', () => {
    const seq = new MessageSequencer();
    const a = seq.next();
    const b = seq.next();
    const c = seq.next();
    if (a !== 1) throw new Error(`Expected 1, got ${a}`);
    if (b !== 2) throw new Error(`Expected 2, got ${b}`);
    if (c !== 3) throw new Error(`Expected 3, got ${c}`);
  });

  testSync('MessageSequencer - wrap adds seq', () => {
    const seq = new MessageSequencer();
    const wrapped = seq.wrap({ type: 'log', message: 'hello' });
    if (wrapped.seq !== 1) throw new Error(`Expected seq 1, got ${wrapped.seq}`);
    if (wrapped.type !== 'log') throw new Error('Original fields should be preserved');
    if (wrapped.message !== 'hello') throw new Error('Original fields should be preserved');
  });

  testSync('MessageSequencer - current returns latest', () => {
    const seq = new MessageSequencer();
    seq.next();
    seq.next();
    seq.next();
    if (seq.current() !== 3) throw new Error(`Expected 3, got ${seq.current()}`);
  });

  testSync('MessageBuffer - push and retrieve', () => {
    const buf = new MessageBuffer(5);
    buf.push({ seq: 1, type: 'log' });
    buf.push({ seq: 2, type: 'status' });
    buf.push({ seq: 3, type: 'log' });
    if (buf.size !== 3) throw new Error(`Expected size 3, got ${buf.size}`);
    if (buf.getLatestSeq() !== 3) throw new Error(`Expected latestSeq 3, got ${buf.getLatestSeq()}`);
    if (buf.getOldestSeq() !== 1) throw new Error(`Expected oldestSeq 1, got ${buf.getOldestSeq()}`);
  });

  testSync('MessageBuffer - ring buffer overflow', () => {
    const buf = new MessageBuffer(3);
    for (let i = 1; i <= 5; i++) {
      buf.push({ seq: i, type: 'log' });
    }
    if (buf.size !== 3) throw new Error(`Expected size 3, got ${buf.size}`);
    if (buf.getOldestSeq() !== 3) throw new Error(`Expected oldestSeq 3, got ${buf.getOldestSeq()}`);
    if (buf.getLatestSeq() !== 5) throw new Error(`Expected latestSeq 5, got ${buf.getLatestSeq()}`);
  });

  testSync('MessageBuffer - getSince returns messages after seq', () => {
    const buf = new MessageBuffer(10);
    for (let i = 1; i <= 5; i++) {
      buf.push({ seq: i, type: 'log', message: `msg${i}` });
    }
    const since3 = buf.getSince(3);
    if (since3.length !== 2) throw new Error(`Expected 2 messages after seq 3, got ${since3.length}`);
    if (since3[0].seq !== 4) throw new Error('First message should be seq 4');
    if (since3[1].seq !== 5) throw new Error('Second message should be seq 5');
  });

  testSync('MessageBuffer - canRecoverFrom returns true when buffer covers range', () => {
    const buf = new MessageBuffer(10);
    for (let i = 5; i <= 10; i++) {
      buf.push({ seq: i, type: 'log' });
    }
    if (!buf.canRecoverFrom(4)) throw new Error('Should be able to recover from seq 4');
    if (!buf.canRecoverFrom(5)) throw new Error('Should be able to recover from seq 5');
    if (!buf.canRecoverFrom(9)) throw new Error('Should be able to recover from seq 9');
  });

  testSync('MessageBuffer - canRecoverFrom returns false when gap exists', () => {
    const buf = new MessageBuffer(3);
    for (let i = 8; i <= 10; i++) {
      buf.push({ seq: i, type: 'log' });
    }
    if (buf.canRecoverFrom(3)) throw new Error('Should NOT be able to recover from seq 3 (gap exists)');
  });

  testSync('MessageBuffer - getSince returns all when sinceSeq is null', () => {
    const buf = new MessageBuffer(10);
    for (let i = 1; i <= 3; i++) {
      buf.push({ seq: i, type: 'log' });
    }
    const all = buf.getSince(null);
    if (all.length !== 3) throw new Error(`Expected 3 messages, got ${all.length}`);
  });

  testSync('MessageBuffer - clear empties buffer', () => {
    const buf = new MessageBuffer(10);
    for (let i = 1; i <= 3; i++) {
      buf.push({ seq: i, type: 'log' });
    }
    buf.clear();
    if (buf.size !== 0) throw new Error('Buffer should be empty after clear');
  });

  console.log('');

  await test('Enqueue task', async () => {
    const task = await taskQueue.enqueue({
      type: 'test_task',
      payload: { test: true },
      priority: 5,
    });
    
    if (!task.id) throw new Error('Task should have an id');
    if (task.type !== 'test_task') throw new Error('Task type mismatch');
    if (task.status !== 'pending') throw new Error('Task should be pending');
  });

  let testTaskId = null;
  
  await test('Enqueue and get task', async () => {
    const task = await taskQueue.enqueue({
      type: 'get_test',
      payload: { value: 42 },
    });
    
    testTaskId = task.id;
    const fetched = await taskQueue.getTask(task.id);
    
    if (!fetched) throw new Error('Task not found');
    if (fetched.payload.value !== 42) throw new Error('Payload mismatch');
  });

  await test('Dequeue task', async () => {
    const enqueued = await taskQueue.enqueue({
      type: 'dequeue_test',
      payload: {},
    });
    
    const dequeued = await taskQueue.dequeue();
    
    if (!dequeued) throw new Error('No task dequeued');
    if (dequeued.id !== enqueued.id) throw new Error('Wrong task dequeued');
    if (dequeued.status !== 'processing') throw new Error('Task should be processing');
  });

  await test('Complete task', async () => {
    const enqueued = await taskQueue.enqueue({
      type: 'complete_test',
      payload: {},
    });
    
    await taskQueue.dequeue();
    const completed = await taskQueue.completeTask(enqueued.id, { result: 'success' });
    
    if (completed.status !== 'completed') throw new Error('Task should be completed');
    if (completed.result.result !== 'success') throw new Error('Result mismatch');
    if (!completed.completedAt) throw new Error('Task should have completedAt');
  });

  await test('Fail task with retry', async () => {
    const enqueued = await taskQueue.enqueue({
      type: 'fail_test',
      payload: {},
      maxRetries: 2,
    });
    
    await taskQueue.dequeue();
    const { task, shouldRetry } = await taskQueue.failTask(enqueued.id, new Error('Test error'));
    
    if (!shouldRetry) throw new Error('Should retry');
    if (task.status !== 'retrying') throw new Error('Task should be retrying');
    if (task.retries !== 1) throw new Error('Retry count should be 1');
  });

  await test('Get pending tasks', async () => {
    await taskQueue.enqueue({ type: 'pending_test_1', payload: {} });
    await taskQueue.enqueue({ type: 'pending_test_2', payload: {} });
    
    const tasks = await taskQueue.getPendingTasks(5);
    
    if (!Array.isArray(tasks)) throw new Error('Should return array');
  });

  await test('Get task counts', async () => {
    const counts = await taskQueue.getTaskCounts();
    
    if (typeof counts.pending !== 'number') throw new Error('Pending count missing');
    if (typeof counts.retry !== 'number') throw new Error('Retry count missing');
    if (typeof counts.deadLetter !== 'number') throw new Error('Dead letter count missing');
  });

  await test('Add task log', async () => {
    const task = await taskQueue.enqueue({ type: 'log_test', payload: {} });
    await taskQueue.addLog(task.id, 'info', 'Test log message');
    
    const updated = await taskQueue.getTask(task.id);
    
    const hasLog = updated.logs.some(log => log.message === 'Test log message');
    if (!hasLog) throw new Error('Log not found');
  });

  await test('Process retry queue', async () => {
    const count = await taskQueue.processRetryQueue();
    if (typeof count !== 'number') throw new Error('Should return count');
  });

  await test('Task priority ordering', async () => {
    await taskQueue.enqueue({ type: 'priority_low', payload: {}, priority: 1 });
    await taskQueue.enqueue({ type: 'priority_high', payload: {}, priority: 10 });
    await taskQueue.enqueue({ type: 'priority_medium', payload: {}, priority: 5 });

    const first = await taskQueue.dequeue();
    if (first.type !== 'priority_high') throw new Error('High priority task should be first');
    
    const second = await taskQueue.dequeue();
    if (second.type !== 'priority_medium') throw new Error('Medium priority task should be second');
    
    const third = await taskQueue.dequeue();
    if (third.type !== 'priority_low') throw new Error('Low priority task should be third');
  });

  console.log('\n=== DAG & Dependency Tests ===\n');

  testSync('DagValidator - simple chain validates', () => {
    const dag = new DagValidator();
    dag.addNode('A', []);
    dag.addNode('B', ['A']);
    dag.addNode('C', ['B']);
    const result = dag.validate();
    if (!result.valid) throw new Error('Should be valid');
    if (!result.topologicalOrder.includes('A')) throw new Error('A should be in order');
  });

  testSync('DagValidator - self-loop detects cycle', () => {
    const dag = new DagValidator();
    dag.addNode('A', ['A']);
    let threw = false;
    try {
      dag.validate();
    } catch (e) {
      if (e.name === 'CycleDetectionError') threw = true;
    }
    if (!threw) throw new Error('Should throw CycleDetectionError');
  });

  testSync('DagValidator - simple cycle A→B→A detects cycle', () => {
    const dag = new DagValidator();
    dag.addNode('A', ['B']);
    dag.addNode('B', ['A']);
    let threw = false;
    try {
      dag.validate();
    } catch (e) {
      if (e.name === 'CycleDetectionError') threw = true;
    }
    if (!threw) throw new Error('Should throw CycleDetectionError for A→B→A cycle');
  });

  testSync('DagValidator - complex cycle detects', () => {
    const dag = new DagValidator();
    dag.addNode('A', ['B']);
    dag.addNode('B', ['C']);
    dag.addNode('C', ['A']);
    let threw = false;
    try {
      dag.validate();
    } catch (e) {
      if (e.name === 'CycleDetectionError' && e.cyclePath.length > 0) threw = true;
    }
    if (!threw) throw new Error('Should throw CycleDetectionError for complex cycle');
  });

  testSync('DagValidator - fromTasks builds graph correctly', () => {
    const tasks = [
      { id: 'A', dependencies: [] },
      { id: 'B', dependencies: ['A'] },
      { id: 'C', dependencies: ['B'] },
    ];
    const dag = DagValidator.fromTasks(tasks);
    const result = dag.validate();
    if (!result.valid) throw new Error('Should be valid DAG');
  });

  await test('Task with empty dependencies goes to pending', async () => {
    const task = await taskQueue.enqueue({
      type: 'no_dep_test',
      payload: {},
      dependencies: [],
    });
    if (task.status !== 'pending') throw new Error(`Expected pending, got ${task.status}`);
  });

  await test('Task with null dependencies goes to pending', async () => {
    const task = await taskQueue.enqueue({
      type: 'null_dep_test',
      payload: {},
      dependencies: null,
    });
    if (task.status !== 'pending') throw new Error(`Expected pending, got ${task.status}`);
  });

  await test('Task with unresolved dependencies goes to waiting', async () => {
    const taskA = await taskQueue.enqueue({
      type: 'dep_task_a',
      payload: {},
    });
    const taskB = await taskQueue.enqueue({
      type: 'dep_task_b',
      payload: {},
      dependencies: [taskA.id],
    });
    if (taskB.status !== 'waiting') throw new Error(`Expected waiting, got ${taskB.status}`);
    if (!taskB.dependencies.includes(taskA.id)) throw new Error('Dependencies should include taskA id');
  });

  await test('Task with completed dependencies goes to pending', async () => {
    const taskX = await taskQueue.enqueue({
      type: 'completed_dep_x',
      payload: {},
    });
    await taskQueue.dequeue();
    await taskQueue.completeTask(taskX.id, { done: true });
    
    const taskY = await taskQueue.enqueue({
      type: 'completed_dep_y',
      payload: {},
      dependencies: [taskX.id],
    });
    
    if (taskY.status !== 'pending') throw new Error(`Expected pending (dep completed), got ${taskY.status}`);
  });

  await test('Completing dependency unlocks waiting task', async () => {
    const taskP = await taskQueue.enqueue({
      type: 'unlock_test_p',
      payload: {},
    });
    const taskQ = await taskQueue.enqueue({
      type: 'unlock_test_q',
      payload: {},
      dependencies: [taskP.id],
    });
    
    const before = await taskQueue.getTask(taskQ.id);
    if (before.status !== 'waiting') throw new Error('Task Q should be waiting');
    
    await taskQueue.dequeue();
    await taskQueue.completeTask(taskP.id, { done: true });
    
    const after = await taskQueue.getTask(taskQ.id);
    if (after.status !== 'pending') throw new Error(`Task Q should be pending after unlock, got ${after.status}`);
  });

  await test('getTaskCounts includes waiting count', async () => {
    const counts = await taskQueue.getTaskCounts();
    if (typeof counts.waiting !== 'number') throw new Error('Missing waiting count');
    if (counts.waiting < 0) throw new Error('Waiting count cannot be negative');
  });

  await test('getWaitingTasks returns waiting tasks', async () => {
    const tasks = await taskQueue.getWaitingTasks(10);
    if (!Array.isArray(tasks)) throw new Error('Should return array');
  });

  console.log(`\n=== Test Results ===`);
  console.log(`Passed: ${passed}`);
  console.log(`Failed: ${failed}`);
  console.log(`Total: ${passed + failed}`);

  await closeRedisConnections();
  process.exit(failed > 0 ? 1 : 0);
}

runTests().catch(async (error) => {
  console.error('Test run failed:', error);
  await closeRedisConnections();
  process.exit(1);
});
