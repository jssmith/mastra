/**
 * Temporal execution engine for Mastra workflows.
 *
 * Unlike InngestExecutionEngine (which wraps individual operations in step.run()),
 * this engine delegates the entire graph execution to a Temporal workflow.
 * The engine's execute() method starts the interpreter workflow and waits for the result.
 */
import type { Client } from '@temporalio/client';
import { DefaultExecutionEngine } from '@mastra/core/workflows';
import type { ExecutionEngineOptions } from '@mastra/core/workflows';
import type { Mastra } from '@mastra/core';
import type { InterpreterWorkflowArgs, InterpreterWorkflowResult } from './types';

export class TemporalExecutionEngine extends DefaultExecutionEngine {
  private client: Client;
  private taskQueue: string;

  constructor({
    mastra,
    client,
    taskQueue,
    options,
  }: {
    mastra?: Mastra;
    client: Client;
    taskQueue: string;
    options: ExecutionEngineOptions;
  }) {
    super({ mastra, options });
    this.client = client;
    this.taskQueue = taskQueue;
  }

  async execute<TState, TInput, TOutput>(params: {
    workflowId: string;
    runId: string;
    resourceId?: string;
    graph: any;
    serializedStepGraph: any[];
    input?: TInput;
    initialState?: TState;
    timeTravel?: any;
    restart?: any;
    resume?: any;
    pubsub: any;
    requestContext: any;
    workflowSpan?: any;
    retryConfig?: { attempts?: number; delay?: number };
    abortController: AbortController;
    outputWriter?: any;
    format?: 'legacy' | 'vnext' | undefined;
    outputOptions?: { includeState?: boolean; includeResumeLabels?: boolean };
    perStep?: boolean;
  }): Promise<TOutput> {
    const temporalWorkflowId = `mastra-${params.workflowId}-${params.runId}`;

    const interpreterArgs: InterpreterWorkflowArgs = {
      workflowId: params.workflowId,
      runId: params.runId,
      resourceId: params.resourceId,
      serializedStepGraph: params.serializedStepGraph,
      input: params.input,
      initialState: params.initialState,
      resume: params.resume,
      retryConfig: params.retryConfig,
      outputOptions: params.outputOptions,
      format: params.format,
      perStep: params.perStep,
    };

    const result = (await this.client.workflow.execute('mastraInterpreter', {
      taskQueue: this.taskQueue,
      workflowId: temporalWorkflowId,
      args: [interpreterArgs],
      searchAttributes: {
        MastraWorkflowId: [params.workflowId],
      },
    })) as InterpreterWorkflowResult;

    // Invoke lifecycle callbacks
    await this.invokeLifecycleCallbacks({
      status: result.status === 'completed' ? 'completed' : result.status === 'suspended' ? 'suspended' : 'failed',
      result: result.result,
      error: result.error,
      steps: result.steps as any,
      runId: params.runId,
      workflowId: params.workflowId,
      resourceId: params.resourceId,
      input: params.input,
      requestContext: params.requestContext,
      state: result.state ?? {},
    } as any);

    return result as unknown as TOutput;
  }
}
