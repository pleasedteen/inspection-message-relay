/** 巡检消息服务的极简 HTTP 客户端 SDK（Node 18+ 全局 fetch）。 */

import { randomUUID } from 'node:crypto';
import {
  ClaimReplay,
  ClaimReplayState,
  DEFAULT_CLAIM_RETRY_WINDOW_MS,
  CLAIM_RETRY_BASE_DELAY_MS,
  CLAIM_RETRY_MAX_DELAY_MS,
  deriveRequestId,
} from './claim-request';

export const SDK_DEFAULT_RETRY_WINDOW_MS = DEFAULT_CLAIM_RETRY_WINDOW_MS;
export {
  CLAIM_RETRY_BASE_DELAY_MS,
  CLAIM_RETRY_MAX_DELAY_MS,
  deriveRequestId,
};

export class ClientError extends Error {
  constructor(
    public readonly status: number,
    public readonly code: string,
    message: string,
    public readonly details?: unknown,
  ) {
    super(message);
  }
  /** 幂等领取重放结算出的明确终态（仅重试/重放时出现）。 */
  get replay(): ClaimReplay | undefined {
    return (this.details as any)?.replay;
  }
}

export type ClaimAttemptState = ClaimReplayState;
export type ClaimAttempt = ClaimReplay;

export interface ClaimTransport {
  baseUrl: string;
  claim(
    sub: string,
    opts: {
      lease_ms?: number;
      device_id?: string;
      request_id?: string;
      meter?: boolean;
      retry_window_ms?: number;
    },
  ): Promise<ClaimResponse>;
}

export interface ClaimCallOptions {
  lease_ms?: number;
  device_id?: string;
  /**
   * 本次逻辑领取的尝试标识（默认进程内随机 UUID）。跨进程重启做幂等重放时，
   * 调用方应提供稳定的 attempt_id，使 SDK 能重算出相同的 request_id。
   */
  attempt_id?: string;
  /** true：本次调用不做自动重试，只发一次（原始/调试用）。 */
  no_retry?: boolean;
  /** 有限自动重试的总窗口，单位毫秒；从首次发出起算，默认 2000，上限 15000。 */
  retry_window_ms?: number;
  /** 首次重试前的退避，单位毫秒，默认 50（指数增长，封顶 500 + 抖动）。 */
  retry_base_delay_ms?: number;
  meter?: boolean;
}

/** 可选的“发送一次”注入点：返回 Promise；实现方可在真实提交后抛错以模拟响应丢失。 */
export type ClaimTransportFn = (
  sub: string,
  requestId: string,
  opts: { lease_ms?: number; device_id?: string; meter?: boolean },
) => Promise<ClaimResponse>;

function sleep(ms: number): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}

function isRetryableTransportError(e: unknown): boolean {
  if (e instanceof ClientError) {
    // 服务端明确给出的业务错误是确定性结果，不重试。
    return e.status >= 500;
  }
  // fetch 网络层失败（连接被拒 / 连接被重置 / 响应截断）等。
  return true;
}

export class InspectionClient {
  /** 可选的“发送一次”注入点（测试/代理用）；不设置时直接 HTTP 调用本服务。 */
  claimTransport?: ClaimTransportFn;

  constructor(public readonly baseUrl: string) {}

  private async request<T>(method: string, path: string, body?: unknown): Promise<T> {
    const res = await fetch(`${this.baseUrl}${path}`, {
      method,
      headers: body === undefined ? undefined : { 'content-type': 'application/json' },
      body: body === undefined ? undefined : JSON.stringify(body),
    });
    const text = await res.text();
    const json = text ? JSON.parse(text) : null;
    if (!res.ok) {
      throw new ClientError(
        res.status,
        json?.error?.code ?? 'HTTP_ERROR',
        json?.error?.message ?? res.statusText,
        json?.error?.details,
      );
    }
    return json as T;
  }

  health() {
    return this.request<{ ok: boolean; time: number }>('GET', '/health');
  }

  register(name: string) {
    return this.request<{ id: string; name: string; effective_at: number; created: boolean }>(
      'POST',
      '/subscriptions',
      { name },
    );
  }

  publish(input: {
    device_id: string;
    payload?: unknown;
    first_deadline_at?: number | string;
    first_claim_ttl_ms?: number;
    idempotency_key?: string;
  }) {
    return this.request<PublishedMessage>('POST', '/messages', input);
  }

  /**
   * 领取下一条消息（服务端幂等）。
   *
   * - 每次逻辑领取由 SDK 生成一个 request_id；服务端据此保证“同一次领取”只结算一次。
   * - 响应在网络中丢失、服务在提交后重启、或本次请求撞上他人重领时，SDK 在有限总窗口内
   *   用同一个 request_id 自动重发，直到拿到确定结果或窗口耗尽。
   * - 可用 `attempt_id` 传入跨进程稳定的尝试标识，使重启后的进程重算出同一 request_id。
   * - `no_retry: true` 只发送一次（观察原始行为/测试注入用）。
   */
  async claim(sub: string, opts: ClaimCallOptions = {}): Promise<ClaimResponse> {
    const attemptId = opts.attempt_id ?? randomUUID();
    const leaseMs = opts.lease_ms;
    const deviceId = opts.device_id;
    const windowMs = clampRetryWindow(opts.retry_window_ms);
    const baseDelay = clampDelay(opts.retry_base_delay_ms);
    const deadline = Date.now() + (opts.no_retry ? 0 : windowMs);

    let requestId = deriveRequestId({
      sub,
      device: deviceId ?? null,
      leaseMs: leaseMs ?? 0,
      attemptId,
    });
    let useRequestId = true;
    let attempt = 0;
    let lastError: unknown;

    for (;;) {
      try {
        const send = this.claimTransport
          ? () =>
              this.claimTransport!(sub, useRequestId ? requestId : randomUUID(), {
                lease_ms: leaseMs,
                device_id: deviceId,
                meter: opts.meter,
              })
          : () => this.claimRaw(sub, useRequestId ? requestId : randomUUID(), opts);
        return await send();
      } catch (e) {
        lastError = e;
        if (e instanceof ClientError && e.code === 'BAD_REQUEST_ID' && useRequestId) {
          // 订阅标识含非可见 ASCII 时的兜底：退回纯随机 request_id（仍具备重试幂等）。
          useRequestId = false;
          continue;
        }
        if (opts.no_retry || !isRetryableTransportError(e)) throw e;
      }
      if (Date.now() >= deadline) {
        // 有限窗口耗尽：结束重试，带上最后一次传输错误，调用方据此判断需要人工介入。
        const cause = lastError instanceof Error ? `: ${lastError.message}` : '';
        throw new Error(
          `claim retry window exhausted after ${attempt + 1} attempt(s)${cause}`,
          { cause: lastError },
        );
      }
      attempt++;
      const backoff = Math.min(
        baseDelay * 2 ** (attempt - 1),
        CLAIM_RETRY_MAX_DELAY_MS,
      );
      const jitter = Math.floor(Math.random() * Math.max(1, Math.floor(backoff / 4)));
      await sleep(Math.min(backoff + jitter, Math.max(0, deadline - Date.now())));
    }
  }

  /**
   * 只发送一次领取请求（不做 SDK 级重试）。显式传 request_id 时由服务端做幂等；
   * 不传则是一次普通领取。夹具/测试的“断线重放”与底层探测用这个入口。
   */
  claimRaw(
    sub: string,
    requestId?: string | null,
    opts: Omit<ClaimCallOptions, 'attempt_id' | 'no_retry' | 'retry_window_ms' | 'retry_base_delay_ms'> = {},
  ): Promise<ClaimResponse> {
    const q = opts.meter ? '?meter=1' : '';
    return this.request('POST', `/subscriptions/${encodeURIComponent(sub)}/claim${q}`, {
      lease_ms: opts.lease_ms,
      device_id: opts.device_id,
      request_id: requestId ?? undefined,
    });
  }

  /**
   * 对一次已知 request_id 的逻辑领取做幂等重放（不做重试）：原结果为空仍返回空；
   * 原租约有效则返回原消息/令牌/到期时间/投递次数；已确认、到期或被取代返回明确终态。
   */
  claimReplay(
    sub: string,
    requestId: string,
    opts: { lease_ms?: number; device_id?: string; meter?: boolean } = {},
  ): Promise<ClaimResponse> {
    return this.claimRaw(sub, requestId, opts);
  }

  ack(sub: string, message_id: string, token: string) {
    return this.request<{ acked: true }>(
      'POST',
      `/subscriptions/${encodeURIComponent(sub)}/ack`,
      { message_id, token },
    );
  }

  cleanup() {
    return this.request<{ decided_at: number; reclaimed_bodies: number }>(
      'POST',
      '/admin/cleanup',
      {},
    );
  }

  stats() {
    return this.request<Record<string, unknown>>('GET', '/admin/stats');
  }

  messageReceipts(id: string) {
    return this.request<any>('GET', `/admin/messages/${id}`);
  }

  queryPlans() {
    return this.request<Record<string, string[]>>('GET', '/admin/query-plans');
  }

  async waitHealthy(timeoutMs = 10_000): Promise<void> {
    const deadline = Date.now() + timeoutMs;
    let lastErr: unknown;
    while (Date.now() < deadline) {
      try {
        await this.health();
        return;
      } catch (e) {
        lastErr = e;
        await new Promise((r) => setTimeout(r, 80));
      }
    }
    throw new Error(`服务在 ${timeoutMs}ms 内未就绪: ${(lastErr as Error)?.message}`);
  }
}

export interface PublishedMessage {
  id: string;
  device_id: string;
  seq: number;
  published_at: number;
  first_deadline_at: number;
  deduped?: boolean;
  recipients?: number;
}

export interface ClaimedMessage extends PublishedMessage {
  payload: unknown;
  lease_token: string;
  lease_expires_at: number;
  delivery_count: number;
  redelivery: boolean;
}

export interface ClaimResponse {
  claim: ClaimedMessage | null;
  blocked?: {
    reason: string;
    device_id: string;
    seq: number;
    message_id: string;
    lease_expires_at: number;
  } | null;
  meter?: unknown;
  server_time: number;
  /** 本次请求的标识（服务端回显）。 */
  request_id?: string;
  /** false 表示本次响应是对同一请求的重放结算（原结果/终态），而不是新领取。 */
  claimed?: boolean;
  /** 幂等重放终态；仅在重放时出现。 */
  replay?: ClaimReplay;
}

function clampRetryWindow(v: unknown): number {
  const n = v === undefined || v === null ? DEFAULT_CLAIM_RETRY_WINDOW_MS : Number(v);
  if (!Number.isFinite(n) || n < 0) return DEFAULT_CLAIM_RETRY_WINDOW_MS;
  return Math.min(Math.floor(n), 15_000);
}

function clampDelay(v: unknown): number {
  const n = v === undefined || v === null ? CLAIM_RETRY_BASE_DELAY_MS : Number(v);
  if (!Number.isFinite(n) || n < 0) return CLAIM_RETRY_BASE_DELAY_MS;
  return Math.floor(n);
}
