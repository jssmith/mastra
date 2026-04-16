/**
 * Integration tests for the agent loop workflow.
 *
 * Requires a running Temporal dev server: `temporal server start-dev`
 * Tests run against localhost:7233.
 *
 * Uses a TestProvider with canned responses to validate the loop
 * mechanics without real API keys.
 */
import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import { Worker, NativeConnection } from '@temporalio/worker';
import { Client, Connection } from '@temporalio/client';
import { AiSdkPlugin } from '@temporalio/ai-sdk';
import type {
  LanguageModelV3,
  LanguageModelV3CallOptions,
  LanguageModelV3Content,
  LanguageModelV3FinishReason,
  LanguageModelV3GenerateResult,
  LanguageModelV3StreamResult,
  LanguageModelV3Usage,
  ProviderV3,
  EmbeddingModelV3,
  ImageModelV3,
  TranscriptionModelV3,
} from '@ai-sdk/provider';
import { setToolRegistry } from '../activities';
import type { AgentLoopConfig, AgentLoopResult, AgentLoopWorkflowArgs } from '../types';

// --- Test Provider (same pattern as sdk-typescript TestProvider) ---

type ModelResponse = LanguageModelV3GenerateResult;

function createFinishReason(
  unified: 'stop' | 'length' | 'content-filter' | 'tool-calls' | 'error' | 'other',
): LanguageModelV3FinishReason {
  return { unified, raw: undefined };
}

function createUsage(inputTokens = 10, outputTokens = 20): LanguageModelV3Usage {
  return {
    inputTokens: { total: inputTokens, noCache: undefined, cacheRead: undefined, cacheWrite: undefined },
    outputTokens: { total: outputTokens, text: undefined, reasoning: undefined },
  };
}

function textResponse(content: string): ModelResponse {
  return {
    content: [{ type: 'text', text: content }],
    finishReason: createFinishReason('stop'),
    usage: createUsage(),
    warnings: [],
  };
}

function toolCallResponse(toolName: string, input: Record<string, unknown>): ModelResponse {
  return {
    content: [
      {
        type: 'tool-call',
        toolCallId: `call_${Date.now()}_${Math.random().toString(36).slice(2, 8)}`,
        toolName,
        input: JSON.stringify(input),
      },
    ],
    finishReason: createFinishReason('tool-calls'),
    usage: createUsage(),
    warnings: [],
  };
}

function multiToolCallResponse(
  calls: Array<{ toolName: string; input: Record<string, unknown> }>,
): ModelResponse {
  const content: LanguageModelV3Content[] = calls.map((c) => ({
    type: 'tool-call' as const,
    toolCallId: `call_${Date.now()}_${Math.random().toString(36).slice(2, 8)}`,
    toolName: c.toolName,
    input: JSON.stringify(c.input),
  }));
  return {
    content,
    finishReason: createFinishReason('tool-calls'),
    usage: createUsage(),
    warnings: [],
  };
}

class TestModel implements LanguageModelV3 {
  readonly specificationVersion = 'v3';
  readonly provider = 'test';
  readonly modelId = 'test-model';
  private generator: Generator<ModelResponse>;

  constructor(generator: Generator<ModelResponse>) {
    this.generator = generator;
  }

  get supportedUrls(): Record<string, RegExp[]> {
    return {};
  }

  async doGenerate(_options: LanguageModelV3CallOptions): Promise<LanguageModelV3GenerateResult> {
    const result = this.generator.next();
    if (result.done) {
      throw new Error('TestModel exhausted: called generate more times than responses configured');
    }
    return result.value;
  }

  doStream(_options: LanguageModelV3CallOptions): PromiseLike<LanguageModelV3StreamResult> {
    throw new Error('Streaming not supported in test provider');
  }
}

class TestProvider implements ProviderV3 {
  readonly specificationVersion = 'v3';
  private generator: Generator<ModelResponse>;

  constructor(responses: ModelResponse[]) {
    this.generator = (function* () {
      yield* responses;
    })();
  }

  languageModel(_modelId: string): LanguageModelV3 {
    return new TestModel(this.generator);
  }

  embeddingModel(_modelId: string): EmbeddingModelV3 {
    throw new Error('Not implemented');
  }

  imageModel(_modelId: string): ImageModelV3 {
    throw new Error('Not implemented');
  }

  transcriptionModel(_modelId: string): TranscriptionModelV3 {
    throw new Error('Not implemented');
  }
}

// --- Tool definitions (schemas only) ---

const LOOKUP_TOOL = {
  name: 'lookup',
  description: 'Look up information by key',
  inputSchema: {
    type: 'object',
    properties: {
      key: { type: 'string', description: 'The key to look up' },
    },
    required: ['key'],
  },
};

const CALCULATE_TOOL = {
  name: 'calculate',
  description: 'Perform a calculation',
  inputSchema: {
    type: 'object',
    properties: {
      expression: { type: 'string', description: 'Math expression' },
    },
    required: ['expression'],
  },
};

// --- Tests ---

describe('agent-loop workflow', () => {
  let client: Client;

  beforeAll(async () => {
    const clientConnection = await Connection.connect({ address: 'localhost:7233' });
    client = new Client({ connection: clientConnection });
  }, 10000);

  /** Helper: create worker with test provider and tool implementations. */
  async function createTestWorker(
    provider: TestProvider,
    tools: Record<string, (args: Record<string, unknown>) => Promise<unknown>>,
    taskQueue: string,
  ): Promise<Worker> {
    const connection = await NativeConnection.connect({ address: 'localhost:7233' });

    // Register tools on the activity side
    setToolRegistry(
      Object.fromEntries(Object.entries(tools).map(([name, fn]) => [name, async (args: Record<string, unknown>) => fn(args)])),
    );

    const plugin = new AiSdkPlugin({ modelProvider: provider });
    const activitiesModule = await import('../activities');

    return Worker.create({
      connection,
      taskQueue,
      workflowsPath: new URL('../agent-loop.ts', import.meta.url).pathname,
      activities: activitiesModule,
      plugins: [plugin],
    });
  }

  it('executes a single tool call loop', async () => {
    const tq = `agent-single-tool-${Date.now()}`;
    const provider = new TestProvider([
      toolCallResponse('lookup', { key: 'capital_of_france' }),
      textResponse('The capital of France is Paris.'),
    ]);

    const worker = await createTestWorker(
      provider,
      {
        lookup: async (args) => {
          const data: Record<string, string> = { capital_of_france: 'Paris', capital_of_japan: 'Tokyo' };
          return { result: data[args.key as string] ?? 'unknown' };
        },
      },
      tq,
    );

    const workerHandle = worker.run();

    try {
      const config: AgentLoopConfig = {
        modelId: 'test-model',
        systemPrompt: 'You are a helpful assistant.',
        maxSteps: 5,
        tools: [LOOKUP_TOOL],
      };

      const result = (await client.workflow.execute('agentLoop', {
        taskQueue: tq,
        workflowId: `test-single-tool-${Date.now()}`,
        args: [{ config, userMessage: 'What is the capital of France?' } satisfies AgentLoopWorkflowArgs],
      })) as AgentLoopResult;

      expect(result.steps).toBe(2);
      expect(result.finishReason).toBe('stop');
      expect(result.text).toContain('Paris');
      expect(result.messages).toHaveLength(5); // system + user + assistant(tool-call) + tool + assistant(text)

      const toolMsg = result.messages.find((m) => m.role === 'tool');
      expect(toolMsg).toBeDefined();
      if (toolMsg?.role === 'tool') {
        expect(toolMsg.content[0].toolName).toBe('lookup');
      }
    } finally {
      worker.shutdown();
      await workerHandle;
    }
  }, 30000);

  it('executes parallel tool calls', async () => {
    const tq = `agent-parallel-tools-${Date.now()}`;
    const provider = new TestProvider([
      multiToolCallResponse([
        { toolName: 'lookup', input: { key: 'capital_of_france' } },
        { toolName: 'calculate', input: { expression: '2 + 2' } },
      ]),
      textResponse('Paris is the capital of France, and 2 + 2 = 4.'),
    ]);

    const worker = await createTestWorker(
      provider,
      {
        lookup: async (args) => {
          const data: Record<string, string> = { capital_of_france: 'Paris' };
          return { result: data[args.key as string] ?? 'unknown' };
        },
        calculate: async (args) => {
          return { result: eval(args.expression as string) };
        },
      },
      tq,
    );

    const workerHandle = worker.run();

    try {
      const config: AgentLoopConfig = {
        modelId: 'test-model',
        systemPrompt: 'You are a helpful assistant.',
        maxSteps: 5,
        tools: [LOOKUP_TOOL, CALCULATE_TOOL],
      };

      const result = (await client.workflow.execute('agentLoop', {
        taskQueue: tq,
        workflowId: `test-parallel-tools-${Date.now()}`,
        args: [{ config, userMessage: "What's the capital of France and 2+2?" } satisfies AgentLoopWorkflowArgs],
      })) as AgentLoopResult;

      expect(result.steps).toBe(2);

      const toolMsg = result.messages.find((m) => m.role === 'tool');
      expect(toolMsg).toBeDefined();
      if (toolMsg?.role === 'tool') {
        expect(toolMsg.content).toHaveLength(2);
        const toolNames = toolMsg.content.map((c) => c.toolName).sort();
        expect(toolNames).toEqual(['calculate', 'lookup']);
      }
    } finally {
      worker.shutdown();
      await workerHandle;
    }
  }, 30000);

  it('respects maxSteps limit', async () => {
    const tq = `agent-max-steps-${Date.now()}`;
    // Every response requests a tool call — should hit maxSteps
    const provider = new TestProvider([
      toolCallResponse('lookup', { key: 'a' }),
      toolCallResponse('lookup', { key: 'b' }),
      toolCallResponse('lookup', { key: 'c' }),
    ]);

    const worker = await createTestWorker(
      provider,
      { lookup: async () => ({ result: 'ok' }) },
      tq,
    );

    const workerHandle = worker.run();

    try {
      const config: AgentLoopConfig = {
        modelId: 'test-model',
        systemPrompt: 'You are a helpful assistant.',
        maxSteps: 2,
        tools: [LOOKUP_TOOL],
      };

      const result = (await client.workflow.execute('agentLoop', {
        taskQueue: tq,
        workflowId: `test-max-steps-${Date.now()}`,
        args: [{ config, userMessage: 'Keep looking things up' } satisfies AgentLoopWorkflowArgs],
      })) as AgentLoopResult;

      expect(result.steps).toBe(2);
      expect(result.finishReason).toBe('max-steps');
    } finally {
      worker.shutdown();
      await workerHandle;
    }
  }, 30000);

  it('fails on unknown tool with non-retryable error', async () => {
    const tq = `agent-unknown-tool-${Date.now()}`;
    const provider = new TestProvider([
      toolCallResponse('nonexistent_tool', { foo: 'bar' }),
    ]);

    const worker = await createTestWorker(
      provider,
      { lookup: async () => ({ result: 'should not be called' }) },
      tq,
    );

    const workerHandle = worker.run();

    try {
      const config: AgentLoopConfig = {
        modelId: 'test-model',
        systemPrompt: 'You are a helpful assistant.',
        maxSteps: 5,
        tools: [LOOKUP_TOOL],
      };

      await expect(
        client.workflow.execute('agentLoop', {
          taskQueue: tq,
          workflowId: `test-unknown-tool-${Date.now()}`,
          args: [{ config, userMessage: 'Do something' } satisfies AgentLoopWorkflowArgs],
        }),
      ).rejects.toThrow();
    } finally {
      worker.shutdown();
      await workerHandle;
    }
  }, 30000);

  it('exposes query handlers', async () => {
    const tq = `agent-queries-${Date.now()}`;
    const provider = new TestProvider([
      toolCallResponse('lookup', { key: 'capital_of_france' }),
      textResponse('Paris is the capital.'),
    ]);

    const worker = await createTestWorker(
      provider,
      { lookup: async () => ({ result: 'Paris' }) },
      tq,
    );

    const workerHandle = worker.run();

    try {
      const config: AgentLoopConfig = {
        modelId: 'test-model',
        systemPrompt: 'You are a helpful assistant.',
        maxSteps: 5,
        tools: [LOOKUP_TOOL],
      };

      const handle = await client.workflow.start('agentLoop', {
        taskQueue: tq,
        workflowId: `test-queries-${Date.now()}`,
        args: [{ config, userMessage: 'What is the capital of France?' } satisfies AgentLoopWorkflowArgs],
      });

      await handle.result();

      const messages = await handle.query('getAgentMessages');
      const stepCount = await handle.query('getAgentStepCount');

      expect(stepCount).toBe(2);
      expect(messages).toHaveLength(5);
    } finally {
      worker.shutdown();
      await workerHandle;
    }
  }, 30000);
});
