# @mastra/temporal Design Decisions

This document captures the key architectural decisions behind the Temporal
integration for Mastra, including alternatives considered and why they were
rejected.

## Overview

The package provides two Temporal workflow types:

1. **`mastraInterpreter`** — executes Mastra step graphs as Temporal workflows
2. **`agentLoop`** — runs the agentic LLM-call → tool-execution → loop cycle
   as a Temporal workflow

Both follow the same principle: **deterministic orchestration in the workflow,
non-deterministic execution in activities**.

---

## Decision 1: Agentic loop in the workflow, not in a single activity

**Choice:** The agent's decision loop (call LLM → inspect response → execute
tools → append results → repeat) runs as workflow code. Each LLM call and each
tool execution is a separate Temporal activity.

**Alternative considered:** Run the entire Mastra agent (including its internal
`dowhile` loop) inside a single `executeStep` activity, which is what happens
today when an agent is used as a Mastra workflow step.

**Why we chose the workflow approach:**
- Individual durability: if the worker crashes after the LLM call but before
  tool execution, only the tool execution retries — the LLM result is already
  in the workflow history.
- Observability: each LLM call and tool call appears as a separate activity in
  the Temporal UI, making it easy to inspect what the agent did.
- Retry granularity: LLM calls and tool calls can have different retry policies
  (e.g., tool calls may be non-retryable for unknown tools).
- Cost: LLM calls are expensive; replaying a failed activity doesn't re-invoke
  the LLM.

**Tradeoff:** The workflow history grows with each loop iteration. We mitigate
this with a `continueAsNew` guard at 20 iterations.

## Decision 2: Tool schemas in the workflow, tool execution in activities

**Choice:** Tool definitions (name, description, JSON schema) are passed into
the workflow as serializable data. Tool `execute()` functions live on the worker
side in a registry and are invoked via the `executeMastraTool` activity.

**Alternative considered:** Passing tool definitions + implementations together,
or using MCP for all tool execution.

**Why this separation:**
- Workflow code runs in Temporal's deterministic sandbox — it cannot call
  external APIs, make network requests, or run arbitrary code. Tool execution
  is inherently non-deterministic.
- Tool schemas are small JSON objects that serialize cleanly. Tool execute
  functions are closures that cannot cross the workflow boundary.
- MCP adds unnecessary indirection for tools that already live in the same
  process. MCP makes sense when Mastra agents use MCP servers, which is a
  separate integration path.

## Decision 3: Use AI SDK's generateText with no auto-loop

**Choice:** Each workflow iteration calls `generateText()` with tools that have
no `execute` function. AI SDK returns tool calls in the response but does not
execute them. The workflow handles execution via activities.

**Alternative considered:** Using AI SDK's built-in tool loop
(`stopWhen: stepCountIs(N)`) where `execute` delegates to proxied activities,
as shown in the SDK test `toolsWorkflow`.

**Why we control the loop:**
- The workflow can inspect messages between iterations (e.g., for custom
  stopping conditions, logging, or metrics).
- `continueAsNew` can only be called from workflow code, not from inside
  AI SDK's internal loop.
- Tool approval (future) requires suspending the workflow mid-loop, which
  needs explicit control flow.
- The loop condition logic (maxSteps, custom stop conditions) is application
  concern, not AI SDK concern.

**Note:** The AI SDK auto-loop approach is valid for simpler cases and is
demonstrated in `@temporalio/ai-sdk`'s own test suite. Both patterns work;
we chose explicit control for the additional flexibility.

## Decision 4: Plain JSON schemas, not AI SDK Schema objects

**Choice:** Tool definitions use plain `Record<string, unknown>` for
`inputSchema`, converted to AI SDK format inside the workflow using
`jsonSchema()`.

**Alternative considered:** Passing pre-built AI SDK `Schema` objects as
workflow arguments.

**Why plain JSON:**
- AI SDK Schema objects may contain symbols, functions, or class metadata
  that don't survive Temporal's JSON serialization.
- The conversion (`jsonSchema(plainObject)`) is deterministic and safe to
  run in workflow code.
- Plain JSON schemas are portable — they work regardless of AI SDK version.

## Decision 5: Shared generator pattern in TestProvider

**Choice:** The `TestProvider` uses a shared generator across all
`languageModel()` calls, ensuring the call index advances correctly.

**Problem solved:** The `AiSdkPlugin` creates a new model instance per
`invokeModel` activity invocation by calling `provider.languageModel()`.
The original `TestProvider` created a new `TestModel` with a reset
`callIndex` per call, causing the agentic loop to get the same (first)
response forever.

## Decision 6: Separate barrel file for multi-workflow registration

**Choice:** `all-workflows.ts` re-exports both `mastraInterpreter` and
`agentLoop`. The worker uses this barrel when `modelProvider` is supplied,
or just the interpreter when it isn't.

**Alternative considered:** Passing an array of paths to `workflowsPath`.

**Why a barrel file:** Temporal's `workflowsPath` accepts a single string
(file or directory). The webpack bundler creates an entrypoint that
`require()`s that single path. A barrel file is the standard way to bundle
multiple workflow modules into one entry point.

## Decision 7: Non-retryable errors for unknown tools

**Choice:** `executeMastraTool` throws `ApplicationFailure.nonRetryable()`
when the tool name is not found in the registry.

**Why:** An unknown tool will never appear on retry — the registry is
populated at worker startup. Retrying would waste time and eventually hit
the retry limit anyway. Failing fast gives clear feedback.

Tool execution errors (e.g., network failures inside a tool) are retryable
by default, with `maximumAttempts: 3`.

## Decision 8: No auto-detection of agent steps in the interpreter

**Choice:** The interpreter treats all steps uniformly via `executeStep`.
The `agentLoop` is a standalone workflow, not automatically dispatched
from the interpreter.

**Alternative considered:** Detecting `step.component === 'AGENT'` in the
interpreter and dispatching to `agentLoop` as a child workflow.

**Why deferred:** Mastra's `createStep(agent)` does not set a `component`
marker on the resulting step. Adding one would require modifying
`@mastra/core`, which is out of scope. Users can explicitly compose the
`agentLoop` workflow into their Temporal workflows.

---

## Future Work

These items are architecturally supported but not yet implemented:

- **Streaming:** Temporal workflows can't stream. Use a pub/sub side channel
  (Redis, NATS, etc.) where activities emit chunks and clients subscribe.
- **Memory:** Load thread history and save messages as activities.
- **Tool approval:** Map to Temporal signals — workflow suspends waiting for
  an approval signal, then continues.
- **Agent networks:** Agents calling agents as nested child workflows.
- **Agent step detection:** Add `component: 'AGENT'` marker in `@mastra/core`
  so the interpreter can auto-dispatch to `agentLoop`.
