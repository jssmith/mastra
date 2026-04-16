/**
 * Agentic loop workflow — runs inside the Temporal workflow sandbox.
 *
 * Implements the LLM-call → tool-execution → loop cycle as a Temporal workflow.
 * Each LLM call goes through @temporalio/ai-sdk's invokeModel activity.
 * Each tool execution goes through the executeMastraTool activity.
 *
 * Key design decisions:
 * - Tool schemas are plain JSON, converted to AI SDK tool format in-workflow (deterministic)
 * - Tools have no execute fn — the workflow dispatches tool calls to activities
 * - AI SDK's built-in tool loop is NOT used (stopWhen defaults to stepCountIs(1))
 * - continueAsNew guard for history growth
 */
import '@temporalio/ai-sdk/lib/load-polyfills';
import { generateText, tool as aiTool, jsonSchema } from 'ai';
import {
  proxyActivities,
  defineQuery,
  setHandler,
  continueAsNew,
} from '@temporalio/workflow';
import { temporalProvider } from '@temporalio/ai-sdk';

import type {
  AgentLoopWorkflowArgs,
  AgentLoopResult,
  AgentLoopConfig,
  AgentMessage,
  AgentToolDefinition,
  ExecuteMastraToolArgs,
  ToolExecutionResult,
} from './types';

const { executeMastraTool } = proxyActivities<{
  executeMastraTool(args: ExecuteMastraToolArgs): Promise<ToolExecutionResult>;
}>({
  startToCloseTimeout: '5 minutes',
  retry: {
    maximumAttempts: 3,
  },
});

// Queries for observability
const getMessagesQuery = defineQuery<AgentMessage[]>('getAgentMessages');
const getStepCountQuery = defineQuery<number>('getAgentStepCount');

/** Maximum loop iterations before forcing continueAsNew to bound history size. */
const CONTINUE_AS_NEW_THRESHOLD = 20;

/**
 * Convert plain JSON schema tool definitions to AI SDK tool format.
 * Deterministic transform — safe in workflow code.
 * Tools have no execute function; the workflow handles execution via activities.
 */
function buildToolSet(tools: AgentToolDefinition[]): Record<string, ReturnType<typeof aiTool>> {
  const toolSet: Record<string, ReturnType<typeof aiTool>> = {};
  for (const t of tools) {
    toolSet[t.name] = aiTool({
      description: t.description,
      inputSchema: jsonSchema(t.inputSchema),
    });
  }
  return toolSet;
}

/**
 * Convert AgentMessage to AI SDK message format.
 * Deterministic transform — safe in workflow code.
 */
function toAiSdkMessage(msg: AgentMessage) {
  switch (msg.role) {
    case 'system':
      return { role: 'system' as const, content: msg.content };
    case 'user':
      return { role: 'user' as const, content: msg.content };
    case 'assistant':
      return { role: 'assistant' as const, content: msg.content };
    case 'tool':
      return { role: 'tool' as const, content: msg.content };
  }
}

/**
 * The agentic loop workflow.
 *
 * Each iteration:
 * 1. Call LLM via generateText (becomes invokeModel activity via TemporalProvider)
 * 2. If no tool calls, return final text
 * 3. Execute tool calls as activities (preserving call order)
 * 4. Append tool results to messages
 * 5. Loop
 */
export async function agentLoop(args: AgentLoopWorkflowArgs): Promise<AgentLoopResult> {
  const { config, userMessage, existingMessages, existingSteps } = args;

  const messages: AgentMessage[] = existingMessages ?? [
    { role: 'system', content: config.systemPrompt },
    { role: 'user', content: userMessage },
  ];
  let steps = existingSteps ?? 0;

  // Register query handlers
  setHandler(getMessagesQuery, () => messages);
  setHandler(getStepCountQuery, () => steps);

  const toolSet = buildToolSet(config.tools);
  const hasTools = config.tools.length > 0;

  while (steps < config.maxSteps) {
    // Guard: continueAsNew to avoid unbounded history growth
    const iterationsThisExecution = steps - (existingSteps ?? 0);
    if (iterationsThisExecution >= CONTINUE_AS_NEW_THRESHOLD) {
      await continueAsNew<typeof agentLoop>({
        config,
        userMessage,
        existingMessages: messages,
        existingSteps: steps,
      });
    }

    // Step 1: Call LLM (becomes invokeModel activity via TemporalProvider)
    const result = await generateText({
      model: temporalProvider.languageModel(config.modelId),
      messages: messages.map(toAiSdkMessage),
      ...(hasTools ? { tools: toolSet } : {}),
    });

    steps++;

    // Step 2: Build assistant message from response
    const assistantContent: AgentMessage & { role: 'assistant' } = {
      role: 'assistant',
      content: [],
    };

    if (result.text) {
      assistantContent.content.push({ type: 'text', text: result.text });
    }

    for (const tc of result.toolCalls) {
      assistantContent.content.push({
        type: 'tool-call',
        toolCallId: tc.toolCallId,
        toolName: tc.toolName,
        input: typeof tc.input === 'string' ? tc.input : JSON.stringify(tc.input),
      });
    }

    messages.push(assistantContent);

    // Step 3: If no tool calls, we're done
    if (result.toolCalls.length === 0) {
      return {
        text: result.text,
        messages,
        steps,
        finishReason: result.finishReason,
      };
    }

    // Step 4: Execute tool calls as activities, preserving order
    const toolResults = await Promise.all(
      result.toolCalls.map((tc) =>
        executeMastraTool({
          toolCallId: tc.toolCallId,
          toolName: tc.toolName,
          args: typeof tc.input === 'string' ? JSON.parse(tc.input) : (tc.input as Record<string, unknown>),
        }),
      ),
    );

    // Step 5: Append tool results to messages in original call order
    const toolMessage: AgentMessage = {
      role: 'tool',
      content: toolResults.map((tr) => ({
        type: 'tool-result' as const,
        toolCallId: tr.toolCallId,
        toolName: tr.toolName,
        output: { type: 'json' as const, value: tr.output },
      })),
    };
    messages.push(toolMessage);
  }

  // maxSteps reached
  const lastAssistant = [...messages].reverse().find((m) => m.role === 'assistant');
  const lastText =
    lastAssistant?.role === 'assistant' ? lastAssistant.content.find((c) => c.type === 'text') : undefined;

  return {
    text: lastText && 'text' in lastText ? lastText.text : '',
    messages,
    steps,
    finishReason: 'max-steps',
  };
}
