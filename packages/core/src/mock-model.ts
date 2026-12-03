import type { LanguageModel, Message, ModelResponse, ToolDescriptor } from './types.js';

export type MockTurn =
  | ModelResponse
  | ((input: {
      turn: number;
      messages: readonly Message[];
      tools: readonly ToolDescriptor[];
    }) => ModelResponse | Promise<ModelResponse>);

/**
 * 脚本化模拟模型（对应 Mastra 测试里的 MockLanguageModelV2 思路）：
 * 按轮次确定性返回剧本响应，并记录每轮收到的 messages 快照，方便验收测试断言回喂内容。
 */
export class ScriptedMockModel implements LanguageModel {
  private turnIndex = 0;
  public readonly recordedCalls: Array<{
    turn: number;
    messages: Message[];
  }> = [];

  constructor(private readonly script: MockTurn[]) {}

  async generate(params: {
    messages: readonly Message[];
    tools: readonly ToolDescriptor[];
    abortSignal?: AbortSignal;
  }): Promise<ModelResponse> {
    const currentTurn = this.turnIndex;
    const entry = this.script[currentTurn];
    if (!entry) {
      throw new Error(`ScriptedMockModel exhausted at turn ${currentTurn + 1} (script length: ${this.script.length})`);
    }
    this.turnIndex += 1;
    // 深拷贝当前 messages 快照，避免后续 push 修改历史断言
    this.recordedCalls.push({
      turn: currentTurn + 1,
      messages: params.messages.map(m => ({ ...m })),
    });

    if (typeof entry === 'function') {
      return await entry({ turn: currentTurn + 1, messages: params.messages, tools: params.tools });
    }
    return entry;
  }
}
