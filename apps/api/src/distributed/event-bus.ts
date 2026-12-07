import { Client, type Notification } from 'pg';

export type ClusterChannel = 'run_available' | 'run_cancel' | 'run_events';

export const ALL_CLUSTER_CHANNELS: readonly ClusterChannel[] = [
  'run_available',
  'run_cancel',
  'run_events',
] as const;

const ALLOWED_CHANNELS: ReadonlySet<string> = new Set<ClusterChannel>(ALL_CLUSTER_CHANNELS);

export function isClusterChannel(value: string): value is ClusterChannel {
  return ALLOWED_CHANNELS.has(value);
}

function assertValidChannel(channel: string): asserts channel is ClusterChannel {
  if (!ALLOWED_CHANNELS.has(channel)) {
    throw new Error(
      `Invalid cluster channel "${channel}". Allowed channels: ${ALL_CLUSTER_CHANNELS.join(', ')}`,
    );
  }
}

export type ClusterMessageHandler = (payload: string) => void;
export type ReconnectHandler = () => void;

export interface ClusterEventBus {
  start(): Promise<void>;
  close(): Promise<void>;
  subscribe(channel: ClusterChannel, handler: ClusterMessageHandler): () => void;
  onReconnect(handler: ReconnectHandler): () => void;
}

export interface PgListenEventBusOptions {
  connectionString: string;
  channels?: ClusterChannel[];
  initialBackoffMs?: number;
  maxBackoffMs?: number;
  onError?: (err: Error) => void;
}

const DEFAULT_INITIAL_BACKOFF_MS = 200;
const DEFAULT_MAX_BACKOFF_MS = 5_000;

/**
 * 基于 PostgreSQL 独占连接 (`pg.Client`) 的集群事件总线 (`LISTEN / NOTIFY`)
 *
 * 关键不变量：
 * 1. 严禁使用 `pg.Pool`，必须独占单条 `pg.Client` 长连接承载 `LISTEN` 会话状态；
 * 2. 通道名称严格经由白名单校验后再拼接 `LISTEN <channel>`，彻底杜绝 SQL 注入；
 * 3. 连接异常断开时采用带抖动的指数退避自动重连，重连成功后自动重新 `LISTEN` 并触发 `onReconnect` 补偿扫描；
 * 4. 订阅回调与重连回调均做 `try/catch` 隔离，单个慢/坏订阅者无法击垮整条总线。
 */
export class PgListenEventBus implements ClusterEventBus {
  private readonly connectionString: string;
  private readonly channels: readonly ClusterChannel[];
  private readonly initialBackoffMs: number;
  private readonly maxBackoffMs: number;
  private readonly onError?: (err: Error) => void;

  private readonly subscribers = new Map<ClusterChannel, Set<ClusterMessageHandler>>();
  private readonly reconnectHandlers = new Set<ReconnectHandler>();

  private client: Client | null = null;
  private connectingClient: Client | null = null;
  private started = false;
  private closed = false;
  private startPromise: Promise<void> | null = null;
  private closePromise: Promise<void> | null = null;

  private reconnectTimer: ReturnType<typeof setTimeout> | null = null;
  private reconnectAttempt = 0;
  private reconnecting = false;
  private generation = 0;

  constructor(options: PgListenEventBusOptions) {
    if (!options.connectionString || !options.connectionString.trim()) {
      throw new Error('PgListenEventBus requires a non-empty connectionString');
    }

    const rawChannels = options.channels ?? [...ALL_CLUSTER_CHANNELS];
    const deduped: ClusterChannel[] = [];
    for (const ch of rawChannels) {
      assertValidChannel(ch);
      if (!deduped.includes(ch)) {
        deduped.push(ch);
      }
    }

    this.connectionString = options.connectionString;
    this.channels = deduped;
    this.initialBackoffMs = Math.max(1, options.initialBackoffMs ?? DEFAULT_INITIAL_BACKOFF_MS);
    this.maxBackoffMs = Math.max(
      this.initialBackoffMs,
      options.maxBackoffMs ?? DEFAULT_MAX_BACKOFF_MS,
    );
    this.onError = options.onError;
  }

  async start(): Promise<void> {
    if (this.closed) {
      throw new Error('Cannot start PgListenEventBus after close()');
    }
    if (this.started) {
      return;
    }
    if (this.startPromise) {
      return this.startPromise;
    }

    const pending = this.connectAndListen(false).finally(() => {
      if (this.startPromise === pending) {
        this.startPromise = null;
      }
    });
    this.startPromise = pending;
    return pending;
  }

  async close(): Promise<void> {
    if (this.closePromise) {
      return this.closePromise;
    }

    this.closed = true;
    this.generation += 1;
    this.reconnecting = false;

    if (this.reconnectTimer !== null) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }

    const activeClient = this.client;
    this.client = null;
    const inFlightClient = this.connectingClient;
    this.connectingClient = null;

    this.subscribers.clear();
    this.reconnectHandlers.clear();

    const clientsToEnd = new Set<Client>();
    if (activeClient) clientsToEnd.add(activeClient);
    if (inFlightClient) clientsToEnd.add(inFlightClient);

    this.closePromise = Promise.all(
      [...clientsToEnd].map(client => this.teardownClient(client)),
    ).then(() => undefined);

    return this.closePromise;
  }

  subscribe(channel: ClusterChannel, handler: ClusterMessageHandler): () => void {
    assertValidChannel(channel);
    if (this.closed) {
      return () => undefined;
    }

    let set = this.subscribers.get(channel);
    if (!set) {
      set = new Set<ClusterMessageHandler>();
      this.subscribers.set(channel, set);
    }
    set.add(handler);

    let active = true;
    return () => {
      if (!active) return;
      active = false;
      const currentSet = this.subscribers.get(channel);
      if (!currentSet) return;
      currentSet.delete(handler);
      if (currentSet.size === 0) {
        this.subscribers.delete(channel);
      }
    };
  }

  onReconnect(handler: ReconnectHandler): () => void {
    if (this.closed) {
      return () => undefined;
    }

    this.reconnectHandlers.add(handler);
    let active = true;
    return () => {
      if (!active) return;
      active = false;
      this.reconnectHandlers.delete(handler);
    };
  }

  private async connectAndListen(isReconnect: boolean): Promise<void> {
    if (this.closed) {
      return;
    }

    const gen = ++this.generation;
    const client = new Client({ connectionString: this.connectionString });
    this.connectingClient = client;

    const onClientError = (err: Error) => {
      if (this.closed || gen !== this.generation) {
        return;
      }
      this.reportError(err);
      if (this.client === client) {
        this.handleUnexpectedDisconnect(client, gen);
      }
    };

    const onClientEnd = () => {
      if (this.closed || gen !== this.generation) {
        return;
      }
      if (this.client === client) {
        this.handleUnexpectedDisconnect(client, gen);
      }
    };

    const onNotification = (msg: Notification) => {
      if (this.closed || gen !== this.generation || this.client !== client) {
        return;
      }
      this.dispatchNotification(msg);
    };

    // 必须在 connect() 之前绑定 error 监听器，防止连接期或断开期触发未捕获 error 事件
    client.on('error', onClientError);
    client.on('end', onClientEnd);
    client.on('notification', onNotification);

    try {
      await client.connect();

      if (this.closed || gen !== this.generation) {
        await this.teardownClient(client);
        return;
      }

      for (const channel of this.channels) {
        assertValidChannel(channel);
        await client.query(`LISTEN ${channel}`);
        if (this.closed || gen !== this.generation) {
          await this.teardownClient(client);
          return;
        }
      }

      if (this.connectingClient === client) {
        this.connectingClient = null;
      }
      this.client = client;
      this.started = true;
      this.reconnectAttempt = 0;
      this.reconnecting = false;

      if (isReconnect) {
        this.notifyReconnectHandlers();
      }
    } catch (err) {
      if (this.connectingClient === client) {
        this.connectingClient = null;
      }
      await this.teardownClient(client);
      if (this.closed || gen !== this.generation) {
        return;
      }
      throw err;
    }
  }

  private handleUnexpectedDisconnect(failedClient: Client, gen: number): void {
    if (this.closed || gen !== this.generation || this.client !== failedClient) {
      return;
    }

    // 推进代际并置空当前连接，避免紧随其后的 end/error 事件重复触发重连
    this.generation += 1;
    this.client = null;
    void this.teardownClient(failedClient);
    this.scheduleReconnect();
  }

  private scheduleReconnect(): void {
    if (this.closed || this.reconnectTimer !== null || this.reconnecting) {
      return;
    }

    const baseDelay = Math.min(
      this.maxBackoffMs,
      this.initialBackoffMs * Math.pow(2, this.reconnectAttempt),
    );
    // 等幅抖动（50% ~ 100%），防止集群节点在数据库重启后形成重连惊群
    const jitteredDelay = Math.max(1, Math.round(baseDelay * (0.5 + Math.random() * 0.5)));
    this.reconnectAttempt += 1;

    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null;
      if (this.closed) {
        return;
      }

      this.reconnecting = true;
      this.connectAndListen(true).catch(err => {
        this.reconnecting = false;
        if (this.closed) {
          return;
        }
        this.reportError(err);
        this.scheduleReconnect();
      });
    }, jitteredDelay);

    this.reconnectTimer.unref();
  }

  private dispatchNotification(msg: Notification): void {
    if (!isClusterChannel(msg.channel)) {
      return;
    }
    const set = this.subscribers.get(msg.channel);
    if (!set || set.size === 0) {
      return;
    }

    const payload = msg.payload ?? '';
    for (const handler of [...set]) {
      if (this.closed) break;
      try {
        handler(payload);
      } catch (err) {
        this.reportError(err);
      }
    }
  }

  private notifyReconnectHandlers(): void {
    for (const handler of [...this.reconnectHandlers]) {
      if (this.closed) break;
      try {
        handler();
      } catch (err) {
        this.reportError(err);
      }
    }
  }

  private async teardownClient(client: Client): Promise<void> {
    client.removeAllListeners('notification');
    client.removeAllListeners('end');
    client.removeAllListeners('error');
    // 保留静默兜底 error 监听，防止 client.end() 拆链期间触发未捕获事件
    client.on('error', () => undefined);
    try {
      await client.end();
    } catch {
      // 关闭连接期间忽略底层 socket 已断开导致的错误
    }
  }

  private reportError(err: unknown): void {
    if (!this.onError) {
      return;
    }
    const normalized = err instanceof Error ? err : new Error(String(err));
    try {
      this.onError(normalized);
    } catch {
      // 忽略外部错误钩子自身抛出的异常
    }
  }
}

export interface InProcessClusterEventBusOptions {
  onError?: (err: Error) => void;
}

/**
 * 进程内轻量事件总线实现，专供单元测试直接注入事件与模拟重连，无需外部 PostgreSQL 实例。
 */
export class InProcessClusterEventBus implements ClusterEventBus {
  private readonly subscribers = new Map<ClusterChannel, Set<ClusterMessageHandler>>();
  private readonly reconnectHandlers = new Set<ReconnectHandler>();
  private readonly onError?: (err: Error) => void;
  private started = false;
  private closed = false;

  constructor(options?: InProcessClusterEventBusOptions) {
    this.onError = options?.onError;
  }

  async start(): Promise<void> {
    if (this.closed) {
      throw new Error('Cannot start InProcessClusterEventBus after close()');
    }
    this.started = true;
  }

  async close(): Promise<void> {
    this.closed = true;
    this.started = false;
    this.subscribers.clear();
    this.reconnectHandlers.clear();
  }

  subscribe(channel: ClusterChannel, handler: ClusterMessageHandler): () => void {
    assertValidChannel(channel);
    if (this.closed) {
      return () => undefined;
    }

    let set = this.subscribers.get(channel);
    if (!set) {
      set = new Set<ClusterMessageHandler>();
      this.subscribers.set(channel, set);
    }
    set.add(handler);

    let active = true;
    return () => {
      if (!active) return;
      active = false;
      const currentSet = this.subscribers.get(channel);
      if (!currentSet) return;
      currentSet.delete(handler);
      if (currentSet.size === 0) {
        this.subscribers.delete(channel);
      }
    };
  }

  onReconnect(handler: ReconnectHandler): () => void {
    if (this.closed) {
      return () => undefined;
    }

    this.reconnectHandlers.add(handler);
    let active = true;
    return () => {
      if (!active) return;
      active = false;
      this.reconnectHandlers.delete(handler);
    };
  }

  emit(channel: ClusterChannel, payload: string): void {
    assertValidChannel(channel);
    if (this.closed) {
      return;
    }
    const set = this.subscribers.get(channel);
    if (!set || set.size === 0) {
      return;
    }
    for (const handler of [...set]) {
      if (this.closed) break;
      try {
        handler(payload);
      } catch (err) {
        this.reportError(err);
      }
    }
  }

  simulateReconnect(): void {
    if (this.closed) {
      return;
    }
    for (const handler of [...this.reconnectHandlers]) {
      if (this.closed) break;
      try {
        handler();
      } catch (err) {
        this.reportError(err);
      }
    }
  }

  isStarted(): boolean {
    return this.started && !this.closed;
  }

  private reportError(err: unknown): void {
    if (!this.onError) {
      return;
    }
    const normalized = err instanceof Error ? err : new Error(String(err));
    try {
      this.onError(normalized);
    } catch {
      // 忽略外部错误钩子异常
    }
  }
}
