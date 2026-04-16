/**
 * Mastra step graph interpreter — runs inside the Temporal workflow sandbox.
 *
 * This is a generic Temporal workflow that receives a serialized Mastra step graph
 * and interprets it, dispatching each step as a Temporal activity. The graph traversal
 * is deterministic (required by Temporal's replay model); all I/O happens in activities.
 */
import {
  proxyActivities,
  defineQuery,
  defineSignal,
  setHandler,
  condition,
  sleep,
  upsertSearchAttributes,
} from '@temporalio/workflow';

import type {
  InterpreterWorkflowArgs,
  InterpreterWorkflowResult,
  StepExecutionResult,
  ExecuteStepArgs,
  EvaluateConditionArgs,
} from './types';

// Type for the serialized step graph entries (mirrors @mastra/core SerializedStepFlowEntry)
// We re-declare a minimal version here because @mastra/core cannot be imported in the sandbox.
interface SerializedStep {
  id: string;
  description?: string;
  component?: string;
  serializedStepFlow?: SerializedStepFlowEntry[];
  mapConfig?: string;
  canSuspend?: boolean;
}

type SerializedStepFlowEntry =
  | { type: 'step'; step: SerializedStep }
  | { type: 'sleep'; id: string; duration?: number; fn?: string }
  | { type: 'sleepUntil'; id: string; date?: string; fn?: string }
  | { type: 'parallel'; steps: { type: 'step'; step: SerializedStep }[] }
  | {
      type: 'conditional';
      steps: { type: 'step'; step: SerializedStep }[];
      serializedConditions: { id: string; fn: string }[];
    }
  | {
      type: 'loop';
      step: SerializedStep;
      serializedCondition: { id: string; fn: string };
      loopType: 'dowhile' | 'dountil';
    }
  | {
      type: 'foreach';
      step: SerializedStep;
      opts: { concurrency: number };
    };

// --- Activity proxies ---

const activities = proxyActivities<{
  executeStep(args: ExecuteStepArgs): Promise<StepExecutionResult>;
  evaluateCondition(args: EvaluateConditionArgs): Promise<boolean>;
}>({
  startToCloseTimeout: '10 minutes',
});

// --- Queries ---

export const getStepResultsQuery = defineQuery<Record<string, StepExecutionResult>>('getStepResults');
export const getWorkflowStateQuery = defineQuery<Record<string, unknown>>('getWorkflowState');

// --- Signals ---

export const resumeSignal = defineSignal<[{ step?: string; payload?: unknown }]>('resume');

// --- Interpreter workflow ---

export async function mastraInterpreter(args: InterpreterWorkflowArgs): Promise<InterpreterWorkflowResult> {
  const stepResults: Record<string, StepExecutionResult> = {};
  const state: Record<string, unknown> = (args.initialState as Record<string, unknown>) ?? {};
  let lastOutput: unknown = args.input;
  let suspended = false;
  let suspendedStep: string | undefined;
  let suspendPayload: unknown;

  // Resume state: set when a resume signal is received
  let resumeReceived = false;
  let resumePayload: unknown;

  // Set custom search attributes for Temporal UI visibility
  upsertSearchAttributes({
    MastraWorkflowId: [args.workflowId],
  });

  // Register query handlers
  setHandler(getStepResultsQuery, () => stepResults);
  setHandler(getWorkflowStateQuery, () => state);

  // Register resume signal handler
  setHandler(resumeSignal, (data) => {
    resumeReceived = true;
    resumePayload = data.payload;
  });

  // If this is a resume invocation, pre-populate step results
  if (args.resume) {
    for (const [stepId, result] of Object.entries(args.resume.stepResults)) {
      stepResults[stepId] = result as unknown as StepExecutionResult;
      state[`result_${stepId}`] = (result as unknown as StepExecutionResult).output;
    }
  }

  try {
    // Execute the graph (top-level is always a sequence)
    for (const entry of args.serializedStepGraph as SerializedStepFlowEntry[]) {
      if (suspended) break;

      const result = await executeEntry(entry, lastOutput, state, stepResults, args, {
        isSuspended: () => suspended,
        setSuspended: (step: string, payload: unknown) => {
          suspended = true;
          suspendedStep = step;
          suspendPayload = payload;
        },
        clearSuspended: () => {
          suspended = false;
          suspendedStep = undefined;
          suspendPayload = undefined;
        },
        waitForResume: async () => {
          await condition(() => resumeReceived);
          resumeReceived = false;
          const payload = resumePayload;
          resumePayload = undefined;
          return payload;
        },
      });

      if (!suspended && result !== undefined) {
        lastOutput = result;
      }
    }
  } catch (err: unknown) {
    const errorMessage = err instanceof Error ? err.message : String(err);
    return {
      status: 'failed',
      steps: stepResults,
      error: errorMessage,
      state,
    };
  }

  if (suspended) {
    return {
      status: 'suspended',
      steps: stepResults,
      state,
      suspendedStep,
      suspendPayload,
    };
  }

  return {
    status: 'completed',
    steps: stepResults,
    result: lastOutput,
    state,
  };
}

// --- Graph traversal ---

interface SuspendControl {
  isSuspended: () => boolean;
  setSuspended: (step: string, payload: unknown) => void;
  clearSuspended: () => void;
  waitForResume: () => Promise<unknown>;
}

async function executeEntry(
  entry: SerializedStepFlowEntry,
  input: unknown,
  state: Record<string, unknown>,
  stepResults: Record<string, StepExecutionResult>,
  args: InterpreterWorkflowArgs,
  suspendCtrl: SuspendControl,
): Promise<unknown> {
  switch (entry.type) {
    case 'step':
      return executeStepEntry(entry.step, input, state, stepResults, args, suspendCtrl);

    case 'parallel':
      return executeParallel(entry.steps, input, state, stepResults, args, suspendCtrl);

    case 'conditional':
      return executeConditional(entry, input, state, stepResults, args, suspendCtrl);

    case 'loop':
      return executeLoop(entry, input, state, stepResults, args, suspendCtrl);

    case 'foreach':
      return executeForeach(entry, input, state, stepResults, args, suspendCtrl);

    case 'sleep':
      if (entry.duration) {
        await sleep(entry.duration);
      }
      return input;

    case 'sleepUntil':
      if (entry.date) {
        const target = new Date(entry.date).getTime();
        const now = Date.now();
        if (target > now) {
          await sleep(target - now);
        }
      }
      return input;
  }
}

async function executeStepEntry(
  step: SerializedStep,
  input: unknown,
  state: Record<string, unknown>,
  stepResults: Record<string, StepExecutionResult>,
  args: InterpreterWorkflowArgs,
  suspendCtrl: SuspendControl,
): Promise<unknown> {
  // If this step has a nested workflow (serializedStepFlow), interpret it recursively
  if (step.serializedStepFlow && step.serializedStepFlow.length > 0) {
    let nestedOutput = input;
    for (const nestedEntry of step.serializedStepFlow as SerializedStepFlowEntry[]) {
      if (suspendCtrl.isSuspended()) break;
      nestedOutput = await executeEntry(nestedEntry, nestedOutput, state, stepResults, args, suspendCtrl);
    }
    return nestedOutput;
  }

  const result = await activities.executeStep({
    stepId: step.id,
    input,
    state: { ...state },
    runId: args.runId,
    workflowId: args.workflowId,
    resourceId: args.resourceId,
    retryConfig: args.retryConfig,
  });

  stepResults[step.id] = result;

  if (result.status === 'suspended') {
    suspendCtrl.setSuspended(step.id, result.suspendPayload);
    // Wait for resume signal
    const resumeData = await suspendCtrl.waitForResume();
    // Re-execute the step with resume data
    state[`resume_${step.id}`] = resumeData;
    const resumeResult = await activities.executeStep({
      stepId: step.id,
      input,
      state: { ...state, [`resume_${step.id}`]: resumeData },
      runId: args.runId,
      workflowId: args.workflowId,
      resourceId: args.resourceId,
      resumeData,
    });
    stepResults[step.id] = resumeResult;
    if (resumeResult.status === 'failed') {
      throw new Error(`Step ${step.id} failed after resume: ${resumeResult.error}`);
    }
    // Resume succeeded — clear the suspended state so the workflow continues
    suspendCtrl.clearSuspended();
    state[`result_${step.id}`] = resumeResult.output;
    return resumeResult.output;
  }

  if (result.status === 'failed') {
    throw new Error(`Step ${step.id} failed: ${result.error}`);
  }

  state[`result_${step.id}`] = result.output;
  return result.output;
}

async function executeParallel(
  steps: { type: 'step'; step: SerializedStep }[],
  input: unknown,
  state: Record<string, unknown>,
  stepResults: Record<string, StepExecutionResult>,
  args: InterpreterWorkflowArgs,
  suspendCtrl: SuspendControl,
): Promise<unknown> {
  const results = await Promise.all(
    steps.map((s) => executeStepEntry(s.step, input, state, stepResults, args, suspendCtrl)),
  );

  // Return a map of step ID → output for downstream consumption
  const merged: Record<string, unknown> = {};
  for (let i = 0; i < steps.length; i++) {
    merged[steps[i]!.step.id] = results[i];
  }
  return merged;
}

async function executeConditional(
  entry: {
    type: 'conditional';
    steps: { type: 'step'; step: SerializedStep }[];
    serializedConditions: { id: string; fn: string }[];
  },
  input: unknown,
  state: Record<string, unknown>,
  stepResults: Record<string, StepExecutionResult>,
  args: InterpreterWorkflowArgs,
  suspendCtrl: SuspendControl,
): Promise<unknown> {
  // Evaluate all conditions
  const conditionResults = await Promise.all(
    entry.serializedConditions.map((c) => activities.evaluateCondition({ conditionFn: c.fn, state })),
  );

  // Execute matching branches
  const matchingSteps = entry.steps.filter((_, i) => conditionResults[i]);

  if (matchingSteps.length === 0) {
    return input;
  }

  const results = await Promise.all(
    matchingSteps.map((s) => executeStepEntry(s.step, input, state, stepResults, args, suspendCtrl)),
  );

  return results.length === 1 ? results[0] : results;
}

async function executeLoop(
  entry: {
    type: 'loop';
    step: SerializedStep;
    serializedCondition: { id: string; fn: string };
    loopType: 'dowhile' | 'dountil';
  },
  input: unknown,
  state: Record<string, unknown>,
  stepResults: Record<string, StepExecutionResult>,
  args: InterpreterWorkflowArgs,
  suspendCtrl: SuspendControl,
): Promise<unknown> {
  let loopInput = input;
  let iteration = 0;
  const maxIterations = 1000;

  while (iteration < maxIterations) {
    if (suspendCtrl.isSuspended()) break;

    const iterStepId = `${entry.step.id}[${iteration}]`;
    const result = await activities.executeStep({
      stepId: entry.step.id,
      input: loopInput,
      state: { ...state, __loopIteration: iteration },
      runId: args.runId,
      workflowId: args.workflowId,
      resourceId: args.resourceId,
    });

    stepResults[iterStepId] = result;

    if (result.status === 'failed') {
      throw new Error(`Loop step ${entry.step.id} iteration ${iteration} failed: ${result.error}`);
    }

    state[`result_${entry.step.id}`] = result.output;
    loopInput = result.output;
    iteration++;

    const conditionMet = await activities.evaluateCondition({
      conditionFn: entry.serializedCondition.fn,
      state,
    });

    if (entry.loopType === 'dountil' && conditionMet) break;
    if (entry.loopType === 'dowhile' && !conditionMet) break;
  }

  return loopInput;
}

async function executeForeach(
  entry: {
    type: 'foreach';
    step: SerializedStep;
    opts: { concurrency: number };
  },
  input: unknown,
  state: Record<string, unknown>,
  stepResults: Record<string, StepExecutionResult>,
  args: InterpreterWorkflowArgs,
  suspendCtrl: SuspendControl,
): Promise<unknown> {
  const items = Array.isArray(input) ? input : [];
  const concurrency = entry.opts.concurrency || items.length;
  const results: unknown[] = [];

  // Process items in batches respecting concurrency
  for (let batchStart = 0; batchStart < items.length; batchStart += concurrency) {
    if (suspendCtrl.isSuspended()) break;

    const batch = items.slice(batchStart, batchStart + concurrency);
    const batchResults = await Promise.all(
      batch.map(async (item, batchIndex) => {
        const itemIndex = batchStart + batchIndex;
        const iterStepId = `${entry.step.id}[${itemIndex}]`;

        const result = await activities.executeStep({
          stepId: entry.step.id,
          input: item,
          state: { ...state, __foreachIndex: itemIndex, __foreachItem: item },
          runId: args.runId,
          workflowId: args.workflowId,
          resourceId: args.resourceId,
        });

        stepResults[iterStepId] = result;

        if (result.status === 'failed') {
          throw new Error(`Foreach step ${entry.step.id}[${itemIndex}] failed: ${result.error}`);
        }

        return result.output;
      }),
    );

    results.push(...batchResults);
  }

  return results;
}
