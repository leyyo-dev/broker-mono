import { backgroundWork, logger, type StopWork } from '@leyyo/core';
import type { AwsSnsClient } from './aws.ts';
import { awsSdk } from './aws-sdk.ts';

/** How the broadcast queues are kept alive and the ones of gone instances removed. */
export interface BroadcastSettings {
  /** How often a running instance renews `leyyo:seen` on its broadcast queues. */
  readonly heartbeatMs: number;
  /** A broadcast queue not seen for this long belongs to a gone instance. */
  readonly staleMs: number;
  /** How often the reaper runs, give or take a quarter; 0 turns it off. */
  readonly reapIntervalMs: number;
  /** The most queues one run of the reaper looks at. */
  readonly reapMax: number;
}

/** A broadcast queue of this instance: `<service>.<purpose>.<instance>` taken apart. */
interface OwnQueue {
  readonly service: string;
  readonly group: string;
  readonly instance: string;
}

/** The tags of a broadcast queue. */
const BROADCAST_TAG = 'leyyo:broadcast';
const GROUP_TAG = 'leyyo:group';
const INSTANCE_TAG = 'leyyo:instance';
const SEEN_TAG = 'leyyo:seen';
/** The first run of the reaper comes within this long of the first broadcast queue. */
const FIRST_REAP_MS = 60_000;
/** The most pages of subscriptions read per topic of a removed queue. */
const MAX_SUBSCRIPTION_PAGES = 20;
/** Errors of a queue or a subscription another instance removed meanwhile. */
const GONE = new Set(['QueueDoesNotExist', 'AWS.SimpleQueueService.NonExistentQueue', 'NotFound']);

const log = logger.named('leyyo.broker.BroadcastQueues');

/**
 * The broadcast queues of a broker. SQS has no idle deletion (Azure's `autoDeleteOnIdle`, GCP's
 * `expirationPolicy`, NATS's `inactive_threshold`), and a broadcast queue has the pod's
 * `HOSTNAME` in its name, so the queue of a pod killed without a graceful stop would get every
 * broadcast message for ever. Every broadcast queue is therefore tagged with its group, its
 * instance and when it was last seen (`leyyo:seen`), which the running instance renews; every
 * instance runs a reaper that removes the tagged queues of its services, with their
 * subscriptions, that were not seen for `staleMs`. Queues without the tags (shared groups, dead
 * letters, queues of older versions) are never touched.
 */
export class BroadcastQueues {
  private readonly _broker: string;
  private readonly _clients: () => AwsSnsClient;
  private readonly _settings: () => BroadcastSettings;
  private readonly _sourcesOf: (policy: string | undefined) => string[];
  /** The running broadcast queues of this instance, by URL. */
  private readonly _own = new Map<string, OwnQueue>();
  /** The services and instances this broker ever had a broadcast queue for, until it closes. */
  private readonly _services = new Set<string>();
  private readonly _instances = new Set<string>();
  /** Where the next run goes on listing, per prefix, when the last one hit `reapMax`. */
  private readonly _cursors = new Map<string, string>();
  private _abort: AbortController | undefined;
  /** Stops the loop that renews the tags; on the timers of `backgroundWork`. */
  private _stopHeartbeat: StopWork | undefined;
  /** Cancels the next planned run of the reaper. */
  private _cancelReap: StopWork | undefined;

  constructor(
    broker: string,
    clients: () => AwsSnsClient,
    settings: () => BroadcastSettings,
    sourcesOf: (policy: string | undefined) => string[],
  ) {
    this._broker = broker;
    this._clients = clients;
    this._settings = settings;
    this._sourcesOf = sourcesOf;
  }

  /**
   * Takes a broadcast queue of this instance (`group` is `<service>.<purpose>.<instance>`): tags
   * it, renews its tags from now on, and starts the reaper with the first one. A failed tagging
   * is logged; the consumer runs anyway, and its queue is never removed by a reaper untagged.
   */
  async adopt(url: string, group: string): Promise<void> {
    const cut = group.lastIndexOf('.');
    const queue: OwnQueue = {
      service: group.slice(0, Math.max(0, group.indexOf('.'))) || group,
      group: cut < 0 ? group : group.slice(0, cut),
      instance: cut < 0 ? group : group.slice(cut + 1),
    };
    this._own.set(url, queue);
    this._services.add(queue.service);
    this._instances.add(queue.instance);
    this._start();
    await this._tag(url, queue);
  }

  /** Stops renewing a queue of this instance, before its consumer deletes it. */
  release(url: string): void {
    this._own.delete(url);
  }

  /** Stops the heartbeat and the reaper, and ends a run on its way; a later `adopt` starts again. */
  close(): void {
    this._abort?.abort();
    this._abort = undefined;
    this._stopHeartbeat?.();
    this._cancelReap?.();
    this._stopHeartbeat = undefined;
    this._cancelReap = undefined;
    this._own.clear();
    this._services.clear();
    this._instances.clear();
    this._cursors.clear();
  }

  private _start(): void {
    if (this._abort !== undefined) {
      return;
    }
    const abort = new AbortController();
    this._abort = abort;
    const { heartbeatMs, reapIntervalMs } = this._settings();
    // Not deferred: a liveness mark left unfinished at the stop matters to nobody (`close` forgets
    // the queues, so its failure is not even logged); the stop must not wait for it.
    this._stopHeartbeat = backgroundWork.every(
      'leyyo.broker.aws.BroadcastQueues.heartbeat',
      heartbeatMs,
      () => Promise.all([...this._own].map(([url, queue]) => this._tag(url, queue))),
    );
    if (reapIntervalMs > 0) {
      // Pods that start together (a rollout) spread their first runs.
      this._schedule(Math.random() * Math.min(FIRST_REAP_MS, reapIntervalMs), abort.signal);
    }
  }

  private _schedule(delayMs: number, signal: AbortSignal): void {
    // A planned run of `backgroundWork`, not deferred: `close` aborts a run on its way, so the stop
    // has nothing to wait for.
    this._cancelReap = backgroundWork.retryLater(
      'leyyo.broker.aws.BroadcastQueues.reap',
      delayMs,
      () =>
        this._reap(signal).finally(() => {
          const { reapIntervalMs } = this._settings();
          if (!signal.aborted && reapIntervalMs > 0) {
            this._schedule(reapIntervalMs * (0.75 + Math.random() / 2), signal);
          }
        }),
    );
  }

  /** Writes the tags of a queue of this instance, `leyyo:seen` with the current time. */
  private async _tag(url: string, queue: OwnQueue): Promise<void> {
    try {
      const { TagQueueCommand } = await awsSdk.sqs();
      await this._clients().sqs.send(
        new TagQueueCommand({
          QueueUrl: url,
          Tags: {
            [BROADCAST_TAG]: 'true',
            [GROUP_TAG]: queue.group,
            [INSTANCE_TAG]: queue.instance,
            [SEEN_TAG]: String(Date.now()),
          },
        }),
      );
    } catch (e) {
      if (this._own.has(url)) {
        log.warn('a broadcast queue could not be marked as alive', e, {
          broker: this._broker,
          queue: this._nameOf(url),
          hint: 'The role needs sqs:TagQueue; without it the queue is never removed when the pod dies.',
        });
      }
    }
  }

  /** One run: the queues of every service of this instance, `reapMax` at most in all. */
  private async _reap(signal: AbortSignal): Promise<void> {
    let budget = this._settings().reapMax;
    for (const service of [...this._services]) {
      if (signal.aborted || budget <= 0) {
        return;
      }
      budget = await this._reapPrefix(`${service}_`, budget, signal);
    }
  }

  /** Looks at the queues whose names start with `prefix`, at most `budget`; answers what is left. */
  private async _reapPrefix(prefix: string, budget: number, signal: AbortSignal): Promise<number> {
    let left = budget;
    let token = this._cursors.get(prefix);
    // A token that fails is dropped, so the next run starts from the beginning.
    this._cursors.delete(prefix);
    try {
      const { ListQueuesCommand } = await awsSdk.sqs();
      while (left > 0 && !signal.aborted) {
        const page = await this._clients().sqs.send(
          new ListQueuesCommand({
            QueueNamePrefix: prefix,
            MaxResults: Math.min(1000, left),
            ...(token === undefined ? {} : { NextToken: token }),
          }),
          { abortSignal: signal },
        );
        const urls = page.QueueUrls ?? [];
        left -= Math.max(1, urls.length);
        for (const url of urls) {
          // An aborted signal fails the calls of a closing broker at once, without a log.
          await this._inspect(url, signal);
        }
        token = page.NextToken;
        if (token === undefined) {
          return left;
        }
      }
      if (token !== undefined && !signal.aborted) {
        this._cursors.set(prefix, token);
      }
    } catch (e) {
      if (!signal.aborted) {
        log.warn('the broadcast queues of gone instances could not be listed', e, {
          broker: this._broker,
          prefix,
          hint: 'The role needs sqs:ListQueues; the queues of dead pods stay until it has it.',
        });
      }
    }
    return left;
  }

  /** Removes a queue when it is a broadcast queue of another instance not seen for `staleMs`. */
  private async _inspect(url: string, signal: AbortSignal): Promise<void> {
    if (this._own.has(url)) {
      return;
    }
    const { DeleteQueueCommand, GetQueueAttributesCommand, ListQueueTagsCommand } =
      await awsSdk.sqs();
    const name = this._nameOf(url);
    // `<service>_<purpose>_<instance>`: a shared group has one `_` less (a long name ends with
    // `_<hash>`, so some still pass); the tags decide.
    if (name.split('_').length < 3) {
      return;
    }
    const { sqs } = this._clients();
    try {
      const staleOf = async (): Promise<number | undefined> => {
        const { Tags } = await sqs.send(new ListQueueTagsCommand({ QueueUrl: url }), {
          abortSignal: signal,
        });
        return this._staleSince(Tags ?? {});
      };
      // Read again right before the deletion: its pod may have come back meanwhile.
      const seen = (await staleOf()) === undefined ? undefined : await staleOf();
      if (seen === undefined || signal.aborted) {
        return;
      }
      const { Attributes } = await sqs.send(
        new GetQueueAttributesCommand({ QueueUrl: url, AttributeNames: ['QueueArn', 'Policy'] }),
        { abortSignal: signal },
      );
      await sqs.send(new DeleteQueueCommand({ QueueUrl: url }), { abortSignal: signal });
      log.info('a broadcast queue of a gone instance is removed', {
        broker: this._broker,
        queue: name,
        seenAt: new Date(seen).toISOString(),
      });
      // The subscriptions go after the queue: without it they deliver nothing, and a FIFO topic
      // takes at most 100 of them.
      const queueArn = Attributes?.QueueArn;
      if (queueArn !== undefined) {
        for (const topicArn of this._sourcesOf(Attributes?.Policy)) {
          await this._unsubscribe(topicArn, queueArn, name, signal);
        }
      }
    } catch (e) {
      if (!signal.aborted && !this._isGone(e)) {
        log.warn('a broadcast queue of a gone instance could not be removed', e, {
          broker: this._broker,
          queue: name,
          hint: 'The role needs sqs:ListQueueTags, sqs:GetQueueAttributes and sqs:DeleteQueue.',
        });
      }
    }
  }

  /** Removes the subscriptions of `topicArn` that deliver to `queueArn`. */
  private async _unsubscribe(
    topicArn: string,
    queueArn: string,
    queue: string,
    signal: AbortSignal,
  ): Promise<void> {
    const { sns } = this._clients();
    const { ListSubscriptionsByTopicCommand, UnsubscribeCommand } = await awsSdk.sns();
    try {
      let token: string | undefined;
      for (let page = 0; page < MAX_SUBSCRIPTION_PAGES && !signal.aborted; page++) {
        const listed = await sns.send(
          new ListSubscriptionsByTopicCommand({
            TopicArn: topicArn,
            ...(token === undefined ? {} : { NextToken: token }),
          }),
          { abortSignal: signal },
        );
        for (const s of listed.Subscriptions ?? []) {
          if (s.Endpoint === queueArn && s.SubscriptionArn !== undefined) {
            await sns.send(new UnsubscribeCommand({ SubscriptionArn: s.SubscriptionArn }), {
              abortSignal: signal,
            });
          }
        }
        token = listed.NextToken;
        if (token === undefined) {
          return;
        }
      }
    } catch (e) {
      if (!signal.aborted && !this._isGone(e)) {
        log.warn('a subscription of a removed broadcast queue could not be removed', e, {
          broker: this._broker,
          queue,
          topicArn,
          hint: 'The role needs sns:ListSubscriptionsByTopic and sns:Unsubscribe.',
        });
      }
    }
  }

  /**
   * When a queue with these tags was last seen, if it is a broadcast queue of another instance
   * not seen for `staleMs`; `undefined` otherwise.
   */
  private _staleSince(tags: Readonly<Record<string, string>>): number | undefined {
    const instance = tags[INSTANCE_TAG];
    const seen = Number(tags[SEEN_TAG]);
    if (
      tags[BROADCAST_TAG] !== 'true' ||
      instance === undefined ||
      this._instances.has(instance) ||
      !Number.isFinite(seen)
    ) {
      return undefined;
    }
    return Date.now() - seen > this._settings().staleMs ? seen : undefined;
  }

  private _isGone(e: unknown): boolean {
    const name = typeof e === 'object' && e !== null ? (e as { name?: unknown }).name : undefined;
    return typeof name === 'string' && GONE.has(name);
  }

  private _nameOf(url: string): string {
    return url.slice(url.lastIndexOf('/') + 1);
  }
}
