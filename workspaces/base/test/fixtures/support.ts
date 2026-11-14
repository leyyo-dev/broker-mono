// Helpers shared by the tests of this package.
import { DeveloperError } from '@leyyo/core';
import type { BrokerOptions } from '@leyyo/broker';
import { BrokerMemory } from '@leyyo/broker/testing';

/** A connected memory broker, attached to the pool. */
export async function openMemory(
  name?: string,
  options: BrokerOptions = {},
): Promise<BrokerMemory> {
  const broker = BrokerMemory.create(name).configure(options).attach();
  await broker.connect();
  return broker;
}

/** The key of the developer error `call` throws, or `undefined` for anything else. */
export function codeOf(call: () => unknown): string | undefined {
  try {
    call();
  } catch (e) {
    return e instanceof DeveloperError ? e.code : undefined;
  }
  return undefined;
}

/** The key of the developer error `call` rejects with, or `undefined` for anything else. */
export async function rejectionCodeOf(call: () => Promise<unknown>): Promise<string | undefined> {
  try {
    await call();
  } catch (e) {
    return e instanceof DeveloperError ? e.code : undefined;
  }
  return undefined;
}

/** Lets timers and calls that are not awaited run for `ms`. */
export function pause(ms = 0): Promise<void> {
  return new Promise((resolve) => {
    setTimeout(resolve, ms);
  });
}
