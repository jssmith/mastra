/**
 * @mastra/temporal — Temporal durable execution for Mastra workflows.
 *
 * Usage:
 * ```ts
 * import { Client } from '@temporalio/client';
 * import { init } from '@mastra/temporal';
 *
 * const client = new Client();
 * const { createWorkflow, createStep } = init(client, { taskQueue: 'my-queue' });
 *
 * const myStep = createStep({
 *   id: 'my-step',
 *   inputSchema: z.object({ name: z.string() }),
 *   outputSchema: z.object({ greeting: z.string() }),
 *   execute: async ({ inputData }) => ({ greeting: `Hello, ${inputData.name}!` }),
 * });
 *
 * const myWorkflow = createWorkflow({ id: 'my-workflow', inputSchema: z.object({ name: z.string() }) })
 *   .then(myStep)
 *   .commit();
 * ```
 */
import type { Client } from '@temporalio/client';
import type { Step } from '@mastra/core/workflows';
import { createStep as coreCreateStep } from '@mastra/core/workflows';
import { createTool } from '@mastra/core/tools';
import { TemporalWorkflow } from './workflow';
import type { TemporalEngineType, TemporalWorkflowConfig } from './types';

export { TemporalWorkflow } from './workflow';
export { TemporalRun } from './run';
export { TemporalExecutionEngine } from './execution-engine';
export { createTemporalWorker } from './worker';
export type {
  TemporalEngineType,
  TemporalWorkflowConfig,
  InterpreterWorkflowArgs,
  InterpreterWorkflowResult,
  StepExecutionResult,
  AgentLoopConfig,
  AgentLoopResult,
  AgentLoopWorkflowArgs,
  AgentMessage,
  AgentToolDefinition,
  ToolExecutionResult,
} from './types';

export interface TemporalInitOptions {
  /** Temporal task queue name. Defaults to 'mastra-default'. */
  taskQueue?: string;
}

/**
 * Initialize Mastra + Temporal integration.
 *
 * Returns factory functions scoped to a Temporal Client instance,
 * following the same pattern as `@mastra/inngest`'s `init()`.
 */
export function init(client: Client, options?: TemporalInitOptions) {
  const taskQueue = options?.taskQueue ?? 'mastra-default';

  return {
    createTool,

    /**
     * Create a Temporal-backed Mastra workflow.
     */
    createWorkflow<
      TWorkflowId extends string,
      TState = any,
      TInput = any,
      TOutput = any,
      TSteps extends Step<string, any, any, any, any, any, TemporalEngineType>[] = Step<
        string,
        any,
        any,
        any,
        any,
        any,
        TemporalEngineType
      >[],
    >(
      params: Omit<TemporalWorkflowConfig<TWorkflowId, TState, TInput, TOutput, TSteps>, 'taskQueue'> & {
        taskQueue?: string;
      },
    ) {
      return new TemporalWorkflow<TSteps, TWorkflowId, TState, TInput, TOutput>(
        { ...params, taskQueue: params.taskQueue ?? taskQueue },
        client,
      );
    },

    /**
     * Create a step for use in Temporal workflows.
     * Accepts step params, agents, tools, or processors.
     */
    createStep: coreCreateStep,
  };
}
