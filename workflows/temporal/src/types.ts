import type { WorkflowConfig, SerializedStepFlowEntry, StepResult, Step } from '@mastra/core/workflows';

/**
 * Engine type marker for Temporal-backed steps and workflows.
 */
export type TemporalEngineType = {
  client: any;
};

/**
 * Temporal-specific workflow configuration.
 * Extends the base WorkflowConfig with Temporal options.
 */
export type TemporalWorkflowConfig<
  TWorkflowId extends string,
  TState,
  TInput,
  TOutput,
  TSteps extends Step<string, any, any, any, any, any, TemporalEngineType>[],
> = WorkflowConfig<TWorkflowId, TState, TInput, TOutput, TSteps> & {
  /** Temporal task queue name. Defaults to 'mastra-default'. */
  taskQueue?: string;
  /** Additional search attributes to set on the Temporal workflow. */
  searchAttributes?: Record<string, unknown[]>;
};

/**
 * Arguments passed to the mastraInterpreter Temporal workflow.
 * Must be JSON-serializable (crosses the workflow boundary).
 */
export interface InterpreterWorkflowArgs {
  workflowId: string;
  runId: string;
  resourceId?: string;
  serializedStepGraph: SerializedStepFlowEntry[];
  input?: unknown;
  initialState?: unknown;
  resume?: {
    steps: string[];
    resumePayload: unknown;
    stepResults: Record<string, StepResult<any, any, any, any>>;
    resumePath?: number[];
    stepExecutionPath?: string[];
    forEachIndex?: number;
    label?: string;
  };
  retryConfig?: { attempts?: number; delay?: number };
  outputOptions?: { includeState?: boolean; includeResumeLabels?: boolean };
  format?: 'legacy' | 'vnext' | undefined;
  perStep?: boolean;
}

/**
 * Result of executing a step within the interpreter workflow.
 */
export interface StepExecutionResult {
  stepId: string;
  status: 'success' | 'failed' | 'suspended';
  output?: unknown;
  error?: string;
  suspendPayload?: unknown;
}

/**
 * Result returned by the mastraInterpreter Temporal workflow.
 */
export interface InterpreterWorkflowResult {
  status: 'completed' | 'failed' | 'suspended';
  steps: Record<string, StepExecutionResult>;
  result?: unknown;
  error?: string;
  state?: Record<string, unknown>;
  suspendedStep?: string;
  suspendPayload?: unknown;
}

/**
 * Arguments passed to the executeStep activity.
 */
export interface ExecuteStepArgs {
  stepId: string;
  input: unknown;
  state: Record<string, unknown>;
  runId: string;
  workflowId: string;
  resourceId?: string;
  retryConfig?: { attempts?: number; delay?: number };
  resumeData?: unknown;
}

/**
 * Arguments passed to the evaluateCondition activity.
 */
export interface EvaluateConditionArgs {
  conditionFn: string;
  state: Record<string, unknown>;
}

// --- Agent loop types ---

/** JSON-serializable value. */
export type JsonValue =
  | null
  | string
  | number
  | boolean
  | JsonValue[]
  | { [key: string]: JsonValue };

/**
 * Plain JSON schema tool definition for the agent loop.
 * Passed into the workflow — no execute functions, no AI SDK Schema objects.
 */
export interface AgentToolDefinition {
  name: string;
  description: string;
  inputSchema: Record<string, unknown>;
}

/**
 * Configuration for the agentic loop workflow.
 * Must be JSON-serializable (crosses the workflow boundary).
 */
export interface AgentLoopConfig {
  modelId: string;
  systemPrompt: string;
  maxSteps: number;
  tools: AgentToolDefinition[];
}

/**
 * Message types for the agent loop, matching LanguageModelV3Message roles.
 */
export type AgentMessage =
  | { role: 'system'; content: string }
  | { role: 'user'; content: string }
  | {
      role: 'assistant';
      content: Array<
        | { type: 'text'; text: string }
        | { type: 'tool-call'; toolCallId: string; toolName: string; input: string }
      >;
    }
  | {
      role: 'tool';
      content: Array<{
        type: 'tool-result';
        toolCallId: string;
        toolName: string;
        output: { type: 'json'; value: JsonValue };
      }>;
    };

/**
 * Result from the executeMastraTool activity.
 */
export interface ToolExecutionResult {
  toolCallId: string;
  toolName: string;
  output: JsonValue;
}

/**
 * Arguments passed to the executeMastraTool activity.
 */
export interface ExecuteMastraToolArgs {
  toolCallId: string;
  toolName: string;
  args: Record<string, unknown>;
}

/**
 * Arguments passed to the agentLoop workflow.
 */
export interface AgentLoopWorkflowArgs {
  config: AgentLoopConfig;
  userMessage: string;
  /** Carried-over messages for continueAsNew. */
  existingMessages?: AgentMessage[];
  /** Carried-over step count for continueAsNew. */
  existingSteps?: number;
}

/**
 * Result returned by the agentLoop workflow.
 */
export interface AgentLoopResult {
  text: string;
  messages: AgentMessage[];
  steps: number;
  finishReason: string;
}
