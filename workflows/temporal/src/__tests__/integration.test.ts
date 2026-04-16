/**
 * Integration tests for @mastra/temporal.
 *
 * Requires a running Temporal dev server: `temporal server start-dev`
 * Tests run against localhost:7233.
 */
import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import { Worker, NativeConnection } from '@temporalio/worker';
import { Client, Connection } from '@temporalio/client';
import { z } from 'zod';
import { createStep } from '@mastra/core/workflows';
// Agent integration is tested via a step that simulates agent behavior
import { setStepRegistry } from '../activities';
import type { InterpreterWorkflowResult, StepExecutionResult } from '../types';

const TASK_QUEUE = 'test-mastra-temporal';

// --- Step definitions ---

const fetchDataStep = createStep({
  id: 'fetch-data',
  inputSchema: z.object({ source: z.string() }),
  outputSchema: z.object({ items: z.array(z.string()) }),
  execute: async ({ inputData }) => {
    return { items: [`item-from-${inputData.source}-1`, `item-from-${inputData.source}-2`] };
  },
});

const processItemsStep = createStep({
  id: 'process-items',
  inputSchema: z.object({ items: z.array(z.string()) }),
  outputSchema: z.object({ processed: z.array(z.string()), count: z.number() }),
  execute: async ({ inputData }) => {
    return {
      processed: inputData.items.map((item: string) => `processed-${item}`),
      count: inputData.items.length,
    };
  },
});

const enrichAStep = createStep({
  id: 'enrich-a',
  inputSchema: z.object({ processed: z.array(z.string()), count: z.number() }),
  outputSchema: z.object({ enriched: z.array(z.string()) }),
  execute: async ({ inputData }) => {
    return { enriched: inputData.processed.map((p: string) => `${p}-enriched-A`) };
  },
});

const enrichBStep = createStep({
  id: 'enrich-b',
  inputSchema: z.object({ processed: z.array(z.string()), count: z.number() }),
  outputSchema: z.object({ enriched: z.array(z.string()) }),
  execute: async ({ inputData }) => {
    return { enriched: inputData.processed.map((p: string) => `${p}-enriched-B`) };
  },
});

const aggregateStep = createStep({
  id: 'aggregate',
  inputSchema: z.any(),
  outputSchema: z.object({ final: z.string(), inputs: z.any() }),
  execute: async ({ inputData }) => {
    return { final: 'aggregated', inputs: inputData };
  },
});

// Step that suspends on first call (no resume data), completes on resume
const approvalStep = createStep({
  id: 'approval',
  inputSchema: z.any(),
  outputSchema: z.object({ approved: z.boolean(), approver: z.string() }),
  execute: async ({ inputData, suspend, resumeData }) => {
    if (!resumeData) {
      // First execution: suspend and wait for approval
      await suspend({ reason: 'needs human approval' });
      // suspend() doesn't return in Mastra's model, but our activity
      // detects the marker and returns status: 'suspended'
    }
    // Resume execution: return the approval
    return { approved: true, approver: (resumeData as any)?.approver ?? 'system' };
  },
});

// Step for conditional branching: routes based on input
const routeHighStep = createStep({
  id: 'route-high',
  inputSchema: z.any(),
  outputSchema: z.object({ route: z.string(), priority: z.string() }),
  execute: async ({ inputData }) => {
    return { route: 'high-priority', priority: 'high' };
  },
});

const routeLowStep = createStep({
  id: 'route-low',
  inputSchema: z.any(),
  outputSchema: z.object({ route: z.string(), priority: z.string() }),
  execute: async ({ inputData }) => {
    return { route: 'low-priority', priority: 'low' };
  },
});

// Counter step for loop testing
let loopCounter = 0;
const incrementStep = createStep({
  id: 'increment',
  inputSchema: z.any(),
  outputSchema: z.object({ count: z.number() }),
  execute: async ({ inputData, state }) => {
    loopCounter++;
    const currentCount = (state as any).__loopIteration ?? 0;
    return { count: currentCount + 1 };
  },
});

// Step for foreach testing
const uppercaseStep = createStep({
  id: 'uppercase',
  inputSchema: z.any(),
  outputSchema: z.object({ value: z.string() }),
  execute: async ({ inputData }) => {
    const item = typeof inputData === 'string' ? inputData : (inputData as any)?.value ?? String(inputData);
    return { value: item.toUpperCase() };
  },
});

// Agent-like step: simulates what createStep(agent) produces
// In real usage, this would be `createStep(new Agent({...}))` which wraps
// agent.stream() into a step execute function. The key behavior we validate:
// 1. Async execution with potentially long-running operation
// 2. Returns structured output
// 3. Accesses Mastra context (state, getStepResult)
const agentStep = createStep({
  id: 'agent-summarizer',
  inputSchema: z.object({ processed: z.array(z.string()), count: z.number() }),
  outputSchema: z.object({ text: z.string() }),
  execute: async ({ inputData, getStepResult }) => {
    // Access a prior step's result (simulates agent using context)
    const fetchResult = getStepResult('fetch-data') as any;
    const source = fetchResult?.items?.[0] ?? 'unknown';

    // Simulate an LLM call with async delay
    await new Promise((r) => setTimeout(r, 50));

    return {
      text: `Summary of ${inputData.count} items from ${source}: ${inputData.processed.join(', ')}`,
    };
  },
});

// --- Test setup ---

let worker: Worker;
let client: Client;

describe('mastra-temporal integration', () => {
  beforeAll(async () => {
    // Build step registry
    const steps: Record<string, any> = {};
    for (const step of [
      fetchDataStep, processItemsStep, enrichAStep, enrichBStep, aggregateStep,
      approvalStep, routeHighStep, routeLowStep, incrementStep, uppercaseStep, agentStep,
    ]) {
      steps[step.id] = step;
    }

    // Set registry (no Mastra instance needed for these simple steps)
    setStepRegistry(steps, {} as any);

    // Connect to Temporal
    const connection = await NativeConnection.connect({ address: 'localhost:7233' });
    const clientConnection = await Connection.connect({ address: 'localhost:7233' });
    client = new Client({ connection: clientConnection });

    // Import activities
    const activitiesModule = await import('../activities');

    worker = await Worker.create({
      connection,
      taskQueue: TASK_QUEUE,
      workflowsPath: new URL('../interpreter.ts', import.meta.url).pathname,
      activities: activitiesModule,
    });

    // Start worker in background (don't await)
    void worker.run();
  }, 30000);

  afterAll(async () => {
    worker?.shutdown();
  });

  it('executes a sequential pipeline', async () => {
    const result = await client.workflow.execute('mastraInterpreter', {
      taskQueue: TASK_QUEUE,
      workflowId: `test-sequential-${Date.now()}`,
      args: [
        {
          workflowId: 'data-pipeline',
          runId: `run-${Date.now()}`,
          serializedStepGraph: [
            { type: 'step', step: { id: 'fetch-data' } },
            { type: 'step', step: { id: 'process-items' } },
          ],
          input: { source: 'api-v2' },
        },
      ],
    }) as InterpreterWorkflowResult;

    expect(result.status).toBe('completed');
    expect(result.steps['fetch-data']?.status).toBe('success');
    expect(result.steps['process-items']?.status).toBe('success');

    const processedOutput = result.steps['process-items'].output as any;
    expect(processedOutput.processed).toEqual([
      'processed-item-from-api-v2-1',
      'processed-item-from-api-v2-2',
    ]);
  }, 15000);

  it('executes parallel branches', async () => {
    const result = await client.workflow.execute('mastraInterpreter', {
      taskQueue: TASK_QUEUE,
      workflowId: `test-parallel-${Date.now()}`,
      args: [
        {
          workflowId: 'parallel-enrichment',
          runId: `run-${Date.now()}`,
          serializedStepGraph: [
            { type: 'step', step: { id: 'fetch-data' } },
            { type: 'step', step: { id: 'process-items' } },
            {
              type: 'parallel',
              steps: [
                { type: 'step', step: { id: 'enrich-a' } },
                { type: 'step', step: { id: 'enrich-b' } },
              ],
            },
            { type: 'step', step: { id: 'aggregate' } },
          ],
          input: { source: 'parallel-test' },
        },
      ],
    }) as InterpreterWorkflowResult;

    expect(result.status).toBe('completed');
    expect(result.steps['enrich-a']?.status).toBe('success');
    expect(result.steps['enrich-b']?.status).toBe('success');
    expect(result.steps['aggregate']?.status).toBe('success');

    const aggregateOutput = result.steps['aggregate'].output as any;
    expect(aggregateOutput.final).toBe('aggregated');
    expect(aggregateOutput.inputs).toHaveProperty('enrich-a');
    expect(aggregateOutput.inputs).toHaveProperty('enrich-b');
  }, 15000);

  it('supports custom search attributes', async () => {
    const workflowId = `test-search-attr-${Date.now()}`;
    await client.workflow.execute('mastraInterpreter', {
      taskQueue: TASK_QUEUE,
      workflowId,
      args: [
        {
          workflowId: 'searchable-workflow',
          runId: `run-${Date.now()}`,
          serializedStepGraph: [{ type: 'step', step: { id: 'fetch-data' } }],
          input: { source: 'test' },
        },
      ],
    });

    // Verify the workflow is searchable by MastraWorkflowId
    const handle = client.workflow.getHandle(workflowId);
    const desc = await handle.describe();
    const searchAttrs = desc.searchAttributes as Record<string, unknown[]>;
    expect(searchAttrs.MastraWorkflowId).toContain('searchable-workflow');
  }, 15000);

  it('supports query handlers', async () => {
    const workflowId = `test-query-${Date.now()}`;
    const result = await client.workflow.execute('mastraInterpreter', {
      taskQueue: TASK_QUEUE,
      workflowId,
      args: [
        {
          workflowId: 'queryable-workflow',
          runId: `run-${Date.now()}`,
          serializedStepGraph: [
            { type: 'step', step: { id: 'fetch-data' } },
            { type: 'step', step: { id: 'process-items' } },
          ],
          input: { source: 'query-test' },
        },
      ],
    });

    // After completion, query should still return step results
    const handle = client.workflow.getHandle(workflowId);
    const stepResults = (await handle.query('getStepResults')) as Record<string, StepExecutionResult>;
    expect(Object.keys(stepResults)).toContain('fetch-data');
    expect(Object.keys(stepResults)).toContain('process-items');

    const workflowState = (await handle.query('getWorkflowState')) as Record<string, unknown>;
    expect(workflowState).toHaveProperty('result_fetch-data');
    expect(workflowState).toHaveProperty('result_process-items');
  }, 15000);

  it('handles sleep entries', async () => {
    const start = Date.now();
    const result = await client.workflow.execute('mastraInterpreter', {
      taskQueue: TASK_QUEUE,
      workflowId: `test-sleep-${Date.now()}`,
      args: [
        {
          workflowId: 'sleep-workflow',
          runId: `run-${Date.now()}`,
          serializedStepGraph: [
            { type: 'step', step: { id: 'fetch-data' } },
            { type: 'sleep', id: 'wait', duration: 1000 },
            { type: 'step', step: { id: 'process-items' } },
          ],
          input: { source: 'sleep-test' },
        },
      ],
    }) as InterpreterWorkflowResult;

    const elapsed = Date.now() - start;
    expect(result.status).toBe('completed');
    expect(elapsed).toBeGreaterThanOrEqual(900); // ~1 second sleep
  }, 15000);

  it('suspends and resumes via signals', async () => {
    const workflowId = `test-suspend-${Date.now()}`;

    // Start the workflow (it will suspend at the approval step)
    const handle = await client.workflow.start('mastraInterpreter', {
      taskQueue: TASK_QUEUE,
      workflowId,
      args: [
        {
          workflowId: 'approval-workflow',
          runId: `run-${Date.now()}`,
          serializedStepGraph: [
            { type: 'step', step: { id: 'fetch-data' } },
            { type: 'step', step: { id: 'approval' } },
          ],
          input: { source: 'suspend-test' },
        },
      ],
    });

    // Wait a bit for the workflow to reach the suspension point
    await new Promise((r) => setTimeout(r, 2000));

    // Check that it's suspended
    const desc = await handle.describe();
    expect(desc.status.name).toBe('RUNNING'); // Still running, waiting for signal

    // Query should show fetch-data completed and approval suspended
    const stepResults = (await handle.query('getStepResults')) as Record<string, StepExecutionResult>;
    expect(stepResults['fetch-data']?.status).toBe('success');
    expect(stepResults['approval']?.status).toBe('suspended');

    // Send resume signal
    await handle.signal('resume', { step: 'approval', payload: { approver: 'alice' } });

    // Wait for completion
    const result = (await handle.result()) as InterpreterWorkflowResult;
    expect(result.status).toBe('completed');
    expect(result.steps['approval']?.status).toBe('success');
    expect((result.steps['approval']?.output as any)?.approved).toBe(true);
  }, 30000);

  it('evaluates conditional branches', async () => {
    const result = await client.workflow.execute('mastraInterpreter', {
      taskQueue: TASK_QUEUE,
      workflowId: `test-conditional-${Date.now()}`,
      args: [
        {
          workflowId: 'conditional-workflow',
          runId: `run-${Date.now()}`,
          serializedStepGraph: [
            { type: 'step', step: { id: 'fetch-data' } },
            {
              type: 'conditional',
              steps: [
                { type: 'step', step: { id: 'route-high' } },
                { type: 'step', step: { id: 'route-low' } },
              ],
              serializedConditions: [
                { id: 'is-high', fn: '(state) => state["result_fetch-data"]?.items?.length > 1' },
                { id: 'is-low', fn: '(state) => state["result_fetch-data"]?.items?.length <= 1' },
              ],
            },
          ],
          input: { source: 'conditional-test' },
        },
      ],
    }) as InterpreterWorkflowResult;

    expect(result.status).toBe('completed');
    // fetch-data returns 2 items, so the "high" branch should execute
    expect(result.steps['route-high']?.status).toBe('success');
    // "low" branch should NOT execute
    expect(result.steps['route-low']).toBeUndefined();
  }, 15000);

  it('executes dowhile loops', async () => {
    loopCounter = 0;
    const result = await client.workflow.execute('mastraInterpreter', {
      taskQueue: TASK_QUEUE,
      workflowId: `test-loop-${Date.now()}`,
      args: [
        {
          workflowId: 'loop-workflow',
          runId: `run-${Date.now()}`,
          serializedStepGraph: [
            {
              type: 'loop',
              step: { id: 'increment' },
              serializedCondition: {
                id: 'keep-going',
                // dowhile: continue while count < 3
                fn: '(state) => (state["result_increment"]?.count ?? 0) < 3',
              },
              loopType: 'dowhile',
            },
          ],
          input: {},
        },
      ],
    }) as InterpreterWorkflowResult;

    expect(result.status).toBe('completed');
    // Should have 3 iterations: count 1, 2, 3 (stops when count >= 3)
    expect(result.steps['increment[0]']?.status).toBe('success');
    expect(result.steps['increment[1]']?.status).toBe('success');
    expect(result.steps['increment[2]']?.status).toBe('success');
    expect(result.steps['increment[3]']).toBeUndefined();
  }, 15000);

  it('executes foreach over array', async () => {
    const result = await client.workflow.execute('mastraInterpreter', {
      taskQueue: TASK_QUEUE,
      workflowId: `test-foreach-${Date.now()}`,
      args: [
        {
          workflowId: 'foreach-workflow',
          runId: `run-${Date.now()}`,
          serializedStepGraph: [
            {
              type: 'foreach',
              step: { id: 'uppercase' },
              opts: { concurrency: 2 },
            },
          ],
          input: ['hello', 'world', 'temporal'],
        },
      ],
    }) as InterpreterWorkflowResult;

    expect(result.status).toBe('completed');
    expect(result.steps['uppercase[0]']?.status).toBe('success');
    expect(result.steps['uppercase[1]']?.status).toBe('success');
    expect(result.steps['uppercase[2]']?.status).toBe('success');
    expect((result.steps['uppercase[0]']?.output as any)?.value).toBe('HELLO');
    expect((result.steps['uppercase[1]']?.output as any)?.value).toBe('WORLD');
    expect((result.steps['uppercase[2]']?.output as any)?.value).toBe('TEMPORAL');
  }, 15000);

  it('runs agent-like steps with context access', async () => {
    const result = await client.workflow.execute('mastraInterpreter', {
      taskQueue: TASK_QUEUE,
      workflowId: `test-agent-${Date.now()}`,
      args: [
        {
          workflowId: 'agent-workflow',
          runId: `run-${Date.now()}`,
          serializedStepGraph: [
            { type: 'step', step: { id: 'fetch-data' } },
            { type: 'step', step: { id: 'process-items' } },
            { type: 'step', step: { id: 'agent-summarizer' } },
          ],
          input: { source: 'agent-test' },
        },
      ],
    }) as InterpreterWorkflowResult;

    expect(result.status).toBe('completed');
    expect(result.steps['agent-summarizer']?.status).toBe('success');

    const agentOutput = result.steps['agent-summarizer'].output as any;
    expect(agentOutput.text).toContain('agent-test');
    expect(agentOutput.text).toContain('processed-');
  }, 15000);
});
