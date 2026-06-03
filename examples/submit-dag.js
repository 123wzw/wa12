require('dotenv').config();

async function submitDagTasks() {
  console.log('=== DAG Task Demo ===\n');

  const taskA = {
    type: 'echo',
    payload: { name: 'Task A' },
    priority: 1,
  };

  const resA = await fetch('http://localhost:3000/api/tasks', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(taskA),
  });
  const dataA = await resA.json();
  const taskAId = dataA.taskId;
  console.log(`✓ Submitted Task A: ${taskAId}`);

  const taskB = {
    type: 'echo',
    payload: { name: 'Task B (depends on A)' },
    priority: 1,
    dependencies: [taskAId],
  };

  const resB = await fetch('http://localhost:3000/api/tasks', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(taskB),
  });
  const dataB = await resB.json();
  const taskBId = dataB.taskId;
  console.log(`✓ Submitted Task B: ${taskBId} (waiting on A)`);
  console.log(`  Task B status: ${dataB.task.status}`);

  const taskC = {
    type: 'echo',
    payload: { name: 'Task C (depends on A & B)' },
    priority: 1,
    dependencies: [taskAId, taskBId],
  };

  const resC = await fetch('http://localhost:3000/api/tasks', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(taskC),
  });
  const dataC = await resC.json();
  const taskCId = dataC.taskId;
  console.log(`✓ Submitted Task C: ${taskCId} (waiting on A & B)`);
  console.log(`  Task C status: ${dataC.task.status}`);

  console.log('\n=== Current Queue Stats ===');
  const statsRes = await fetch('http://localhost:3000/api/stats');
  const stats = await statsRes.json();
  console.log(`Pending: ${stats.counts.pending}`);
  console.log(`Waiting: ${stats.counts.waiting}`);
  console.log(`Retry: ${stats.counts.retry}`);
  console.log(`Dead Letter: ${stats.counts.deadLetter}`);

  console.log('\n=== Waiting Tasks ===');
  const waitingRes = await fetch('http://localhost:3000/api/tasks/waiting');
  const waitingData = await waitingRes.json();
  for (const task of waitingData.tasks) {
    console.log(`  - ${task.id.substring(0, 8)}...: ${task.status} (deps: ${task.dependencies?.length || 0})`);
  }

  console.log('\n=== Monitoring tasks (press Ctrl+C to exit) ===');
  console.log('Run this command to monitor WebSocket: node tests/websocket-client.js');
  console.log('\nTask execution order: A → B → C');
  console.log('Task A will execute first. When A completes, B unlocks. When B completes, C unlocks.');
}

submitDagTasks().catch(err => {
  console.error('Error:', err.message);
  if (err.code === 'ECONNREFUSED') {
    console.log('\nAPI server not running. Start it first with: npm run start:api');
  }
});
