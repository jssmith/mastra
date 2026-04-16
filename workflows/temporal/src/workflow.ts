/**
 * TemporalWorkflow — extends the base Mastra Workflow with Temporal-specific lifecycle.
 */
import type { Client } from '@temporalio/client';
import { Workflow } from '@mastra/core/workflows';
import type { Step, ExecutionGraph, SerializedStepFlowEntry, StepWithComponent } from '@mastra/core/workflows';
import { TemporalRun } from './run';
import type { TemporalEngineType, TemporalWorkflowConfig } from './types';

export class TemporalWorkflow<
  TSteps extends Step<string, any, any, any, any, any, TemporalEngineType>[],
  TWorkflowId extends string = string,
  TState = any,
  TInput = any,
  TOutput = any,
  TPrevSchema = TInput,
> extends Workflow<TemporalEngineType, TSteps, TWorkflowId, TState, TInput, TOutput, TPrevSchema> {
  public readonly client: Client;
  public readonly taskQueue: string;

  constructor(
    params: TemporalWorkflowConfig<TWorkflowId, TState, TInput, TOutput, TSteps>,
    client: Client,
  ) {
    const { taskQueue, searchAttributes, ...workflowParams } = params;
    super(workflowParams as any);
    this.client = client;
    this.taskQueue = taskQueue ?? 'mastra-default';
    (this as any).engineType = 'temporal';
  }

  /**
   * Create a TemporalRun for this workflow.
   */
  async createRun(options?: { runId?: string; resourceId?: string; disableScorers?: boolean }): Promise<any> {
    const runId = options?.runId ?? crypto.randomUUID();

    const run = new TemporalRun<TemporalEngineType, TSteps, TState, TInput, TOutput>(
      {
        workflowId: this.id,
        runId,
        resourceId: options?.resourceId,
        executionEngine: (this as any).executionEngine,
        executionGraph: (this as any).executionGraph as ExecutionGraph,
        serializedStepGraph: (this as any).serializedStepGraph as SerializedStepFlowEntry[],
        mastra: (this as any).__mastra,
        retryConfig: (this as any).retryConfig,
        cleanup: () => (this as any).runs?.delete(runId),
        workflowSteps: (this as any).steps as Record<string, StepWithComponent>,
        workflowEngineType: 'temporal' as any,
        validateInputs: (this as any).__options?.validateInputs,
      },
      this.client,
      this.taskQueue,
    );

    // Cache the run
    if ((this as any).runs) {
      (this as any).runs.set(runId, run);
    }

    return run;
  }
}
