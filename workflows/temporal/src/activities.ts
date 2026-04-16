/**
 * Temporal activities for Mastra step execution.
 *
 * These run in the Temporal worker process (normal Node.js, not the sandbox).
 * The step registry is populated by createTemporalWorker() before the worker starts.
 */
import { ApplicationFailure } from '@temporalio/activity';
import type { Mastra } from '@mastra/core';
import type { StepWithComponent } from '@mastra/core/workflows';
import type { StepExecutionResult, ExecuteStepArgs, EvaluateConditionArgs, ExecuteMastraToolArgs, ToolExecutionResult } from './types';

// Sentinel error thrown by suspend() to halt step execution
class SuspendError extends Error {
  public readonly payload: unknown;
  constructor(payload: unknown) {
    super('__mastra_suspend__');
    this.payload = payload;
  }
}

// Module-level state populated by createTemporalWorker()
let stepRegistry: Record<string, StepWithComponent> = {};
let mastraInstance: Mastra | undefined;

/**
 * Populate the step registry with Mastra step implementations.
 * Must be called before the Temporal worker starts processing tasks.
 */
export function setStepRegistry(steps: Record<string, StepWithComponent>, mastra: Mastra): void {
  stepRegistry = steps;
  mastraInstance = mastra;
}

/**
 * Execute a Mastra step as a Temporal activity.
 * Looks up the step by ID in the registry and calls its execute function.
 */
export async function executeStep(args: ExecuteStepArgs): Promise<StepExecutionResult> {
  const step = stepRegistry[args.stepId];
  if (!step) {
    throw ApplicationFailure.nonRetryable(
      `Unknown step: ${args.stepId}. Available steps: ${Object.keys(stepRegistry).join(', ')}`,
    );
  }

  if (!step.execute) {
    throw ApplicationFailure.nonRetryable(`Step ${args.stepId} has no execute function`);
  }

  if (!mastraInstance) {
    throw ApplicationFailure.nonRetryable('Mastra instance not initialized. Call setStepRegistry() first.');
  }

  try {
    // Build a minimal StepResult store for getStepResult()
    const stepResultStore: Record<string, unknown> = {};
    for (const [key, value] of Object.entries(args.state)) {
      if (key.startsWith('result_')) {
        stepResultStore[key.slice(7)] = value;
      }
    }

    const executeParams = {
      inputData: args.input,
      mastra: mastraInstance,
      runId: args.runId,
      workflowId: args.workflowId,
      resourceId: args.resourceId,
      retryCount: 0,
      resumeData: args.resumeData,
      state: args.state,
      setState: async (newState: Record<string, unknown>) => {
        Object.assign(args.state, newState);
      },
      getInitData: () => args.input,
      getStepResult: (stepId: string) => stepResultStore[stepId],
      requestContext: {},
      engine: {},
      abortSignal: AbortSignal.timeout(9 * 60 * 1000), // 9 minutes (under activity timeout)
      suspend: (payload?: unknown) => {
        // Throw to halt step execution; caught below and converted to 'suspended' status
        throw new SuspendError(payload);
      },
      bail: (result: unknown) => {
        return { __mastra_bail: true, result } as any;
      },
      abort: () => {
        throw ApplicationFailure.nonRetryable('Step aborted');
      },
      writer: { write: () => {} },
    } as any;

    const output = await step.execute(executeParams);

    return {
      stepId: args.stepId,
      status: 'success',
      output,
    };
  } catch (err: unknown) {
    if (err instanceof SuspendError) {
      return {
        stepId: args.stepId,
        status: 'suspended',
        suspendPayload: err.payload,
      };
    }
    const message = err instanceof Error ? err.message : String(err);
    return {
      stepId: args.stepId,
      status: 'failed',
      error: message,
    };
  }
}

// --- Agent tool execution ---

// Module-level tool registry populated by createTemporalWorker()
type ToolImplementation = (args: Record<string, unknown>, context: { mastra?: Mastra }) => Promise<unknown>;
let toolRegistry: Record<string, ToolImplementation> = {};

/**
 * Populate the tool registry with Mastra tool implementations.
 * Must be called before the Temporal worker starts processing tasks.
 */
export function setToolRegistry(tools: Record<string, ToolImplementation>): void {
  toolRegistry = { ...tools };
}

/**
 * Execute a Mastra tool as a Temporal activity.
 * Looks up the tool by name in the registry and calls its execute function.
 */
export async function executeMastraTool(args: ExecuteMastraToolArgs): Promise<ToolExecutionResult> {
  const impl = toolRegistry[args.toolName];
  if (!impl) {
    throw ApplicationFailure.nonRetryable(
      `Unknown tool: ${args.toolName}. Available tools: ${Object.keys(toolRegistry).join(', ')}`,
    );
  }

  const output = await impl(args.args, { mastra: mastraInstance });
  return {
    toolCallId: args.toolCallId,
    toolName: args.toolName,
    output: output as ToolExecutionResult['output'],
  };
}

/**
 * Evaluate a serialized condition function against the current workflow state.
 */
export async function evaluateCondition(args: EvaluateConditionArgs): Promise<boolean> {
  try {
    const fn = new Function('state', `return (${args.conditionFn})(state)`);
    return Boolean(fn(args.state));
  } catch (err: unknown) {
    const message = err instanceof Error ? err.message : String(err);
    throw ApplicationFailure.nonRetryable(`Failed to evaluate condition: ${message}`);
  }
}
