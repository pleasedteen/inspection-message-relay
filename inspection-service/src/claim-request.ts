/**
 * 幂等领取请求的公共定义与纯函数（服务端、SDK、夹具共用）。
 *
 * 这里刻意不依赖 node:sqlite，便于把 client.ts 当作轻量 SDK 使用。
 */
import { createHash } from 'node:crypto';
import { ApiError } from './errors';
import { MeterSnapshot } from './meter';

/** 领取请求自动重试的有限总窗口（从客户端第一次发出算起的墙钟毫秒）。 */
export const DEFAULT_CLAIM_RETRY_WINDOW_MS = 2_000;
export const MAX_CLAIM_RETRY_WINDOW_MS = 15_000;
/** 首次重试的退避，之后指数增长并带小抖动。 */
export const CLAIM_RETRY_BASE_DELAY_MS = 50;
export const CLAIM_RETRY_MAX_DELAY_MS = 500;

/** 重放一次既有领取请求时结算出的终态。 */
export type ClaimReplayState =
  | 'claimed' // 原租约仍有效：返回原消息、原令牌、原到期时间、原投递次数
  | 'acked' // 原租约已在有效期内被确认
  | 'lease_expired' // 原租约到期未确认
  | 'superseded' // 原租约被同订阅其他工作者的新领取取代（旧令牌失效）
  | 'empty'; // 原结果为空

/** 幂等领取重放的终态快照（原结果为空时 payload 为 null 且 state='empty'）。 */
export interface ClaimReplay {
  request_id: string;
  state: ClaimReplayState;
  outcome: 'ok' | 'empty';
  message_id: string | null;
  payload: unknown;
  device_id: string | null;
  seq: number | null;
  published_at: number | null;
  first_deadline_at: number | null;
  body_reclaimed: boolean | null;
  lease_token: string | null;
  lease_expires_at: number | null;
  delivery_count: number | null;
  redelivery: boolean | null;
  blocked: Record<string, unknown> | null;
}

/** 服务端结算后的领取响应（HTTP 层会按需附加计量）。 */
export interface ClaimResult {
  claim: Record<string, unknown> | null;
  blocked?: Record<string, unknown> | null;
  meter: MeterSnapshot;
  server_time: number;
  /** 本次请求的标识（请求未带 request_id 时省略）。 */
  request_id?: string;
  /** false 表示这是同一请求的重试：返回原结果 / 终态，而不是一次新领取。 */
  claimed?: boolean;
  /** 幂等重放的终态；仅 request_id 命中已有记录时出现。 */
  replay?: ClaimReplay;
}

/** 校验 SDK 生成的领取请求标识；不合法抛 400，未提供返回 null。 */
export function normalizeRequestId(v: unknown): string | null {
  if (v === undefined || v === null || v === '') return null;
  if (typeof v !== 'string') {
    throw new ApiError(400, 'BAD_REQUEST_ID', 'request_id 必须是字符串');
  }
  const s = v.trim();
  if (s.length === 0) return null;
  if (s.length > 200 || !/^[\x21-\x7e]+$/.test(s)) {
    throw new ApiError(400, 'BAD_REQUEST_ID', 'request_id 必须是 1..200 个可见 ASCII 字符');
  }
  return s;
}

/**
 * 确定性请求标识：同一逻辑领取（订阅 + 设备 + 租约 + 稳定 attempt id）在进程重启后
 * 重算得到同一个值，因此重启前后发送的是“同一次领取”。
 */
export function deriveRequestId(parts: {
  sub: string;
  device?: string | null;
  leaseMs: number;
  attemptId: string;
}): string {
  const h = createHash('sha256');
  h.update('claim:v1\0');
  h.update(parts.sub);
  h.update('\0');
  h.update(parts.device ?? '');
  h.update('\0');
  h.update(String(parts.leaseMs));
  h.update('\0');
  h.update(parts.attemptId);
  return `c1_${h.digest('hex').slice(0, 40)}`;
}
