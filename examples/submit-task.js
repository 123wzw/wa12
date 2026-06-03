require('dotenv').config();

async function submitTask() {
  const taskData = {
    type: process.argv[2] || 'example',
    payload: {
      value: 'test',
      timestamp: Date.now(),
      args: process.argv.slice(3),
    },
    priority: 5,
  };

  try {
    const response = await fetch('http://localhost:3000/api/tasks', {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
      },
      body: JSON.stringify(taskData),
    });

    const result = await response.json();
    
    if (response.ok) {
      console.log('Task submitted successfully!');
      console.log(`Task ID: ${result.taskId}`);
      console.log(`Task Status: ${result.task.status}`);
      console.log(`View task: http://localhost:3000/api/tasks/${result.taskId}`);
    } else {
      console.error('Failed to submit task:', result);
    }
  } catch (error) {
    console.error('Error:', error.message);
  }
}

submitTask();
