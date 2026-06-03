class CycleDetectionError extends Error {
  constructor(message, cyclePath = []) {
    super(message);
    this.name = 'CycleDetectionError';
    this.cyclePath = cyclePath;
  }
}

class DagValidator {
  constructor() {
    this.graph = new Map();
  }

  addNode(nodeId, dependencies = []) {
    if (!this.graph.has(nodeId)) {
      this.graph.set(nodeId, new Set());
    }
    for (const dep of dependencies) {
      this.graph.get(nodeId).add(dep);
    }
  }

  addEdge(fromId, toId) {
    if (!this.graph.has(fromId)) {
      this.graph.set(fromId, new Set());
    }
    if (!this.graph.has(toId)) {
      this.graph.set(toId, new Set());
    }
    this.graph.get(toId).add(fromId);
  }

  validate() {
    const inDegree = new Map();
    for (const [nodeId, deps] of this.graph.entries()) {
      inDegree.set(nodeId, deps.size);
    }

    const queue = [];
    for (const [nodeId, degree] of inDegree.entries()) {
      if (degree === 0) {
        queue.push(nodeId);
      }
    }

    const visited = new Set();
    const topologicalOrder = [];

    while (queue.length > 0) {
      const nodeId = queue.shift();
      visited.add(nodeId);
      topologicalOrder.push(nodeId);

      for (const [otherId, deps] of this.graph.entries()) {
        if (deps.has(nodeId)) {
          inDegree.set(otherId, inDegree.get(otherId) - 1);
          if (inDegree.get(otherId) === 0) {
            queue.push(otherId);
          }
        }
      }
    }

    if (visited.size !== this.graph.size) {
      const unvisited = [];
      for (const nodeId of this.graph.keys()) {
        if (!visited.has(nodeId)) {
          unvisited.push(nodeId);
        }
      }

      const cycle = this._findCycle(unvisited[0]);

      throw new CycleDetectionError(
        'Cycle detected in task dependency graph',
        cycle
      );
    }

    return {
      valid: true,
      topologicalOrder,
    };
  }

  _findCycle(startNode) {
    const visited = new Set();
    const path = [];

    const dfs = (nodeId) => {
      if (path.includes(nodeId)) {
        const cycleStart = path.indexOf(nodeId);
        return path.slice(cycleStart).concat(nodeId);
      }

      if (visited.has(nodeId)) {
        return null;
      }

      visited.add(nodeId);
      path.push(nodeId);

      const deps = this.graph.get(nodeId) || new Set();
      for (const dep of deps) {
        const cycle = dfs(dep);
        if (cycle) {
          return cycle;
        }
      }

      path.pop();
      return null;
    };

    return dfs(startNode) || [startNode];
  }

  static fromTasks(tasks) {
    const dag = new DagValidator();

    for (const task of tasks) {
      dag.addNode(task.id, task.dependencies || []);
    }

    return dag;
  }
}

async function validateTaskDependencies(task, getTaskFn) {
  const dependencies = task.dependencies || [];
  
  if (dependencies.length === 0) {
    return { valid: true };
  }

  for (const depId of dependencies) {
    const depTask = await getTaskFn(depId);
    if (!depTask) {
      return {
        valid: false,
        error: `Dependency task not found: ${depId}`,
      };
    }
  }

  const allTasks = [];
  const seen = new Set();

  async function collectTasks(taskId) {
    if (seen.has(taskId)) return;
    seen.add(taskId);

    const t = await getTaskFn(taskId);
    if (t) {
      allTasks.push({ id: t.id, dependencies: t.dependencies || [] });
      for (const dep of t.dependencies || []) {
        await collectTasks(dep);
      }
    }
  }

  await collectTasks(task.id);
  for (const depId of dependencies) {
    await collectTasks(depId);
  }

  allTasks.push({ id: task.id, dependencies });

  const dag = DagValidator.fromTasks(allTasks);
  
  try {
    const result = dag.validate();
    return { valid: true, topologicalOrder: result.topologicalOrder };
  } catch (error) {
    if (error.name === 'CycleDetectionError') {
      return {
        valid: false,
        error: error.message,
        cyclePath: error.cyclePath,
      };
    }
    throw error;
  }
}

module.exports = {
  DagValidator,
  CycleDetectionError,
  validateTaskDependencies,
};
