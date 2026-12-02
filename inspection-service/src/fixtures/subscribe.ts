#!/usr/bin/env node
/**
 * 本地订阅夹具：代表一个巡检组（或组内一个工作者）长轮询领取并处理。
 *
 * 正常处理并确认：
 *   node dist/fixtures/subscribe.js --name inspectors-a --max 5 --work-ms 200
 *
 * 模拟“领到任务后断线/崩溃，不确认”（用于租期重投演示/测试）：
 *   node dist/fixtures/subscribe.js --name inspectors-a --mode drop --lease-ms 1500
 *
 * 断线后想重放同一次领取（而不是等租期重领）时，drop 模式会输出本次 request_id；
 * 用同一 request_id 触发重放，观察服务端给出的明确终态：
 *   node dist/fixtures/subscribe.js --name inspectors-a --mode replay --request-id <id>
 *
 * 关键事件以 @@READY@@<json> / @@CLAIM@@<json> / @@ACK@@<json> / @@REPLAY@@<json> /
 * @@DONE@@<json> 输出，便于自动化解析；
 * drop 模式用 fs.writeSync 强制把最后一行写入管道后立即退出。
 */
import fs from 'node:fs';
import { InspectionClient, ClaimedMessage } from '../client';

interface SubArgs {
  url: string;
  name: string;
  leaseMs: number;
  max: number;
  mode: 'ack' | 'drop' | 'replay';
  workMs: number;
  device?: string;
  pollMs: number;
  attemptId?: string;
  requestId?: string;
}

function parse(): SubArgs {
  const a: Record<string, string> = {};
  for (let i = 2; i < process.argv.length; i++) {
    const k = process.argv[i];
    if (!k.startsWith('--')) continue;
    const key = k.slice(2);
    const next = process.argv[i + 1];
    if (next === undefined || next.startsWith('--')) {
      a[key] = 'true';
    } else {
      a[key] = next;
      i++;
    }
  }
  return {
    url: a.url ?? a.base ?? 'http://127.0.0.1:8787',
    name: a.name ?? 'inspectors-a',
    leaseMs: Number(a['lease-ms'] ?? 8000),
    max: Number(a.max ?? 1),
    mode: (a.mode as 'ack' | 'drop' | 'replay') ?? 'ack',
    workMs: Number(a['work-ms'] ?? 200),
    device: a.device,
    pollMs: Number(a['poll-ms'] ?? 100),
    attemptId: a['attempt-id'],
    requestId: a['request-id'],
  };
}

function emit(marker: string, obj: unknown): void {
  fs.writeSync(1, `${marker}${JSON.stringify(obj)}\n`);
}

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

async function main(): Promise<void> {
  const args = parse();
  const client = new InspectionClient(args.url);
  await client.waitHealthy();
  const sub = await client.register(args.name);
  emit('@@READY@@', { id: sub.id, name: sub.name, effective_at: sub.effective_at });

  // replay 模式：对一次已知请求做幂等重放，不产生新领取。
  if (args.mode === 'replay') {
    if (!args.requestId) {
      throw new Error('replay 模式需要 --request-id');
    }
    const res = await client.claimReplay(sub.id, args.requestId, {
      lease_ms: args.leaseMs,
      device_id: args.device,
    });
    emit('@@REPLAY@@', {
      request_id: res.request_id,
      state: res.replay?.state,
      claim: res.claim,
      replay: res.replay,
      server_time: res.server_time,
    });
    emit('@@DONE@@', { handled: res.claim ? 1 : 0, replayed: true });
    return;
  }

  const attemptId = args.attemptId ?? `attempt-${process.pid}-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`;

  let handled = 0;
  while (handled < args.max) {
    // 每个逻辑领取用自己的稳定 attempt 标识；同一进程内重复调用（如 mock 网络重发）
    // 会重算出同一个 request_id，由服务端幂等结算。
    const res = await client.claim(sub.id, {
      lease_ms: args.leaseMs,
      device_id: args.device,
      attempt_id: `${attemptId}#${handled}`,
      retry_window_ms: args.mode === 'drop' ? 0 : undefined,
    });
    const msg: ClaimedMessage | null = res.claim;
    if (!msg) {
      // 原请求结算为空但重放回来：不重试、不换新请求，避免“空结果”掩盖真正的新消息。
      if (res.replay) {
        emit('@@REPLAY@@', {
          request_id: res.request_id,
          state: res.replay.state,
          claim: null,
          replay: res.replay,
          server_time: res.server_time,
        });
      }
      if (args.max === Infinity) {
        process.stdout.write('.');
      }
      await sleep(args.pollMs);
      continue;
    }
    handled++;
    emit('@@CLAIM@@', {
      message_id: msg.id,
      device_id: msg.device_id,
      seq: msg.seq,
      token: msg.lease_token,
      lease_expires_at: msg.lease_expires_at,
      delivery_count: msg.delivery_count,
      redelivery: msg.redelivery,
      payload: msg.payload,
      request_id: res.request_id,
      replayed: res.claimed === false,
      replay_state: res.replay?.state,
    });

    if (args.mode === 'drop') {
      // 不发 ack，立即退出，模拟工作者断线/崩溃；服务端只依赖租期判定。
      fs.writeSync(1, `[subscriber:${args.name}] DROP after claim, exiting without ack\n`);
      process.exit(0);
    }

    // 重放回来的是原租约：令牌仍有效，可以直接确认；终态（已确认/过期/被取代）则不能再确认。
    if (res.claimed === false && res.replay && res.replay.state !== 'claimed') {
      fs.writeSync(
        1,
        `[subscriber:${args.name}] replay state=${res.replay.state}, nothing to ack\n`,
      );
      continue;
    }

    await sleep(args.workMs);
    await client.ack(sub.id, msg.id, msg.lease_token);
    emit('@@ACK@@', { message_id: msg.id, seq: msg.seq });
    fs.writeSync(
      1,
      `[subscriber:${args.name}] processed ${msg.device_id}#${msg.seq}` +
        ` (delivery=${msg.delivery_count}) and acked\n`,
    );
  }
  emit('@@DONE@@', { handled });
}

main().catch((e) => {
  console.error(e);
  process.exit(1);
});
