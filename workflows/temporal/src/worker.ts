/**
 * Helper to create a Temporal Worker configured for Mastra workflow execution.
 */
import { Worker } from '@temporalio/worker';
import type { NativeConnection, WorkerOptions } from '@temporalio/worker';
import type { ProviderV3 } from '@ai-sdk/provider';
import type { Mastra } from '@mastra/core';
import type { StepWithComponent } from '@mastra/core/workflows';
import { setStepRegistry, setToolRegistry } from './activities';
import { TemporalWorkflow } from './workflow';

type ToolImplementation = (args: Record<string, unknown>, context: { mastra?: Mastra }) => Promise<unknown>;

export interface CreateTemporalWorkerOptions {
  /** The Mastra instance containing registered workflows. */
  mastra: Mastra;
  /** Temporal native connection. If omitted, connects to localhost:7233. */
  connection?: NativeConnection;
  /** Temporal namespace. Defaults to 'default'. */
  namespace?: string;
  /** Task queue name. Must match the taskQueue used in workflow registration. Defaults to 'mastra-default'. */
  taskQueue?: string;
  /**
   * AI SDK model provider for agent LLM calls.
   * When provided, an AiSdkPlugin is created so that generateText() calls
   * in the agent loop workflow become invokeModel activities.
   */
  modelProvider?: ProviderV3;
  /**
   * Tool implementations for the agent loop.
   * Keys are tool names, values are execute functions.
   * Registered alongside the step registry on the worker.
   */
  tools?: Record<string, ToolImplementation>;
  /** Additional worker options (merged with generated options). */
  workerOptions?: Partial<WorkerOptions>;
}

/**
 * Create a Temporal Worker pre-configured with Mastra workflow and agent activities.
 *
 * Usage:
 * ```ts
 * const worker = await createTemporalWorker({
 *   mastra,
 *   taskQueue: 'my-queue',
 *   modelProvider: openaiProvider,  // enables agent loop LLM calls
 *   tools: { lookup: async (args) => ... },
 * });
 * await worker.run();
 * ```
 */
export async function createTemporalWorker(options: CreateTemporalWorkerOptions): Promise<Worker> {
  const { mastra, taskQueue = 'mastra-default' } = options;

  // Build the step registry from all TemporalWorkflow instances
  const allSteps: Record<string, StepWithComponent> = {};
  const workflows = mastra.listWorkflows();

  for (const wf of Object.values(workflows)) {
    if (wf instanceof TemporalWorkflow) {
      const steps = (wf as any).steps as Record<string, StepWithComponent> | undefined;
      if (steps) {
        Object.assign(allSteps, steps);
      }
    }
  }

  // Populate the activity-level step registry
  setStepRegistry(allSteps, mastra);

  // Populate the tool registry if tools are provided
  if (options.tools) {
    setToolRegistry(options.tools);
  }

  // Import activities module for the worker
  const activitiesModule = await import('./activities');

  // Build plugins list
  const plugins = [];
  if (options.modelProvider) {
    const { AiSdkPlugin } = await import('@temporalio/ai-sdk');
    plugins.push(new AiSdkPlugin({ modelProvider: options.modelProvider }));
  }

  // Convert file:// URL from import.meta.resolve to a filesystem path
  const toPath = (url: string) => new URL(url).pathname;

  // When a model provider is supplied, register both the interpreter and
  // agent-loop workflows. Otherwise only the interpreter is needed.
  const workflowsPath = options.modelProvider
    ? toPath(import.meta.resolve('@mastra/temporal/all-workflows'))
    : toPath(import.meta.resolve('@mastra/temporal/interpreter'));

  const worker = await Worker.create({
    connection: options.connection,
    namespace: options.namespace,
    taskQueue,
    workflowsPath,
    activities: activitiesModule,
    ...(plugins.length > 0 ? { plugins } : {}),
    ...options.workerOptions,
  });

  return worker;
}
