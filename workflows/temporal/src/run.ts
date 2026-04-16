/**
 * TemporalRun — extends the base Mastra Run with Temporal-specific execution.
 *
 * start() → client.workflow.execute() (blocking)
 * startAsync() → client.workflow.start() (fire-and-forget)
 * resume() → handle.signal('resume', payload)
 * cancel() → handle.cancel()
 * watch() → poll getStepResults query
 */
import type { Client, WorkflowHandle } from '@temporalio/client';
import { Run } from '@mastra/core/workflows';
import type { Step } from '@mastra/core/workflows';
import type {
  TemporalEngineType,
  InterpreterWorkflowArgs,
  InterpreterWorkflowResult,
  StepExecutionResult,
} from './types';

export class TemporalRun<
  TEngineType extends TemporalEngineType = TemporalEngineType,
  TSteps extends Step<string, any, any, any, any, any, TEngineType>[] = any[],
  TState = any,
  TInput = any,
  TOutput = any,
> extends (Run as any) {
  private client: Client;
  private taskQueue: string;
  private serializedStepGraph: any[];

  constructor(params: any, client: Client, taskQueue: string) {
    super(params);
    this.client = client;
    this.taskQueue = taskQueue;
    this.serializedStepGraph = params.serializedStepGraph;
  }

  private get temporalWorkflowId(): string {
    return `mastra-${(this as any).workflowId}-${(this as any).runId}`;
  }

  private buildInterpreterArgs(overrides?: Partial<InterpreterWorkflowArgs>): InterpreterWorkflowArgs {
    return {
      workflowId: (this as any).workflowId,
      runId: (this as any).runId,
      resourceId: (this as any).resourceId,
      serializedStepGraph: this.serializedStepGraph,
      ...overrides,
    };
  }

  /**
   * Start the workflow and wait for completion.
   */
  async start(args: any): Promise<any> {
    const interpreterArgs = this.buildInterpreterArgs({
      input: args.inputData,
      initialState: args.initialState,
    });

    const result = await this.client.workflow.execute('mastraInterpreter', {
      taskQueue: this.taskQueue,
      workflowId: this.temporalWorkflowId,
      args: [interpreterArgs],
      searchAttributes: {
        MastraWorkflowId: [(this as any).workflowId],
      },
    });

    return result;
  }

  /**
   * Start the workflow without waiting for completion.
   */
  async startAsync(args: any): Promise<{ runId: string }> {
    const interpreterArgs = this.buildInterpreterArgs({
      input: args.inputData,
      initialState: args.initialState,
    });

    await this.client.workflow.start('mastraInterpreter', {
      taskQueue: this.taskQueue,
      workflowId: this.temporalWorkflowId,
      args: [interpreterArgs],
      searchAttributes: {
        MastraWorkflowId: [(this as any).workflowId],
      },
    });

    return { runId: (this as any).runId };
  }

  /**
   * Resume a suspended workflow by sending a signal.
   */
  async resume(params: any): Promise<any> {
    const handle = this.client.workflow.getHandle(this.temporalWorkflowId);
    await handle.signal('resume', { step: params.step, payload: params.resumeData });
    return handle.result();
  }

  /**
   * Cancel the running workflow.
   */
  async cancel(): Promise<void> {
    const handle = this.client.workflow.getHandle(this.temporalWorkflowId);
    await handle.cancel();
  }

  /**
   * Watch workflow progress by polling the getStepResults query.
   * Returns an unsubscribe function.
   */
  watch(cb: any): () => void {
    let active = true;
    const seen = new Set<string>();

    const poll = async () => {
      const handle = this.client.workflow.getHandle(this.temporalWorkflowId);
      while (active) {
        try {
          const results = (await handle.query('getStepResults')) as Record<string, StepExecutionResult>;
          for (const [stepId, result] of Object.entries(results)) {
            if (!seen.has(stepId)) {
              seen.add(stepId);
              cb({ type: 'step-result', stepId, data: result });
            }
          }
        } catch {
          // Workflow may have completed or not started yet
        }
        await new Promise((r) => setTimeout(r, 500));
      }
    };

    void poll();
    return () => {
      active = false;
    };
  }

  /**
   * Get the Temporal workflow handle for advanced operations.
   */
  getHandle(): WorkflowHandle {
    return this.client.workflow.getHandle(this.temporalWorkflowId);
  }
}
