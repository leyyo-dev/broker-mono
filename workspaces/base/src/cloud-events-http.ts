import { DeveloperError, type MessagingTarget } from '@leyyo/core';
import type { DeliveryOutcome, WireMessage } from './base.ts';
import { listeners, type ListenerDeliverOptions } from './listener.ts';

/** An HTTP request carrying CloudEvents, as far as `cloudEventsHttp` reads it. */
export interface CloudEventsHttpRequest {
  /** The headers; names in any case, a list joined with `, `. */
  readonly headers: Readonly<Record<string, string | readonly string[] | undefined>>;
  /** The body as text (an object is taken as the parsed JSON body). */
  readonly body: string | object | undefined;
}

/** Options of `cloudEventsHttp.deliver`. */
export interface CloudEventsHttpOptions extends Omit<ListenerDeliverOptions, 'topic' | 'messages'> {
  /**
   * The topic of the listener of the events: fixed, or read from each event (`(event) =>
   * event.type`); the event's `type` when left out.
   */
  readonly topic?: MessagingTarget | ((event: CloudEventsHttpEvent) => MessagingTarget);
}

/** The attributes of a CloudEvent `cloudEventsHttp` read, its extensions as text. */
export interface CloudEventsHttpEvent {
  readonly id: string;
  readonly source: string;
  readonly type: string;
  readonly specversion: string;
  /** Every other attribute given as text (`time`, `subject`, `dataschema`, extensions). */
  readonly attributes: Readonly<Record<string, string>>;
}

/** What `cloudEventsHttp.deliver` did with the events of one request, in their order. */
export interface CloudEventsHttpResult {
  readonly events: readonly CloudEventsHttpEvent[];
  readonly outcomes: readonly DeliveryOutcome[];
  /**
   * The status to answer: 200 when every event was acknowledged, else 503, so the sender
   * (Eventarc, Event Grid, Knative) delivers the request again.
   */
  readonly status: 200 | 503;
}

/**
 * The CloudEvents HTTP binding (CNCF CloudEvents 1.0) for event triggers: Eventarc, Event Grid,
 * Knative and any sender of CloudEvents over HTTP post their events, and the pushed listeners
 * (`listeners.useMode('push')`) handle them as broker messages.
 */
export interface CloudEventsHttp {
  /**
   * Reads the CloudEvents of a request: binary (`ce-*` headers, the body the data), structured
   * (`application/cloudevents+json`) or a batch (`application/cloudevents-batch+json`), and hands
   * each to the pushed listener of its topic through `listeners.deliver`, as a broker message:
   * the data the JSON body, `id` the `event-id` (so the listener's event ledger drops a second
   * delivery) and the correlation id when the request carries none, `dataversion` (or a
   * `dataschema` ending in `v<n>`) the data version, the attributes as `ce-*` headers.
   * @throws {DeveloperError} `leyyo.broker.not-cloud-event` for a request that carries no
   * CloudEvent or misses `id`, `source`, `type` or `specversion`; and the errors of
   * `listeners.deliver` (no pushed listener of the topic).
   */
  deliver(
    request: CloudEventsHttpRequest,
    options?: CloudEventsHttpOptions,
  ): Promise<CloudEventsHttpResult>;
}

/** The content type of a structured event. */
const STRUCTURED = 'application/cloudevents+json';
/** The content type of a batch of structured events. */
const BATCH = 'application/cloudevents-batch+json';
/** The prefix of the attributes as headers in the HTTP binding. */
const PREFIX = 'ce-';
/** A data schema whose last part names the version: `.../order-created/v2`, `...:v2`. */
const SCHEMA_VERSION = /[/.:]v([1-9][0-9]*)$/;

/** One event as a broker message, with its attributes. */
interface ReadEvent {
  readonly event: CloudEventsHttpEvent;
  readonly wire: WireMessage;
}

class CloudEventsHttpImpl implements CloudEventsHttp {
  async deliver(
    request: CloudEventsHttpRequest,
    options: CloudEventsHttpOptions = {},
  ): Promise<CloudEventsHttpResult> {
    const { topic: topicOption, ...deliver } = options;
    const read = this._read(request);
    const outcomes: DeliveryOutcome[] = [];
    // One deliver per event: the events of a batch may go to listeners of different topics.
    for (const { event, wire } of read) {
      const topic =
        topicOption === undefined
          ? event.type
          : typeof topicOption === 'function'
            ? topicOption(event)
            : topicOption;
      const [outcome] = await listeners.deliver({ ...deliver, topic, messages: [wire] });
      if (outcome !== undefined) {
        outcomes.push(outcome);
      }
    }
    return {
      events: read.map((r) => r.event),
      outcomes,
      status: outcomes.every((o) => o.isAcked) ? 200 : 503,
    };
  }

  /** The events of a request. */
  private _read(request: CloudEventsHttpRequest): ReadEvent[] {
    const headers = this._headersOf(request.headers);
    const type = (headers['content-type'] ?? '').toLowerCase();
    if (type.startsWith(BATCH)) {
      const batch = this._json(request.body);
      if (!Array.isArray(batch)) {
        throw this._notEvent('a batch is a JSON array of events');
      }
      return batch.map((e: unknown) => this._structured(e, headers));
    }
    if (type.startsWith(STRUCTURED)) {
      return [this._structured(this._json(request.body), headers)];
    }
    const fields: Record<string, string> = {};
    for (const [name, value] of Object.entries(headers)) {
      if (name.startsWith(PREFIX)) {
        fields[name.slice(PREFIX.length)] = value;
      }
    }
    const body = request.body;
    const value =
      body === undefined ? 'null' : typeof body === 'string' ? body : JSON.stringify(body);
    return [this._event(fields, value, headers)];
  }

  /** A structured event: its attributes and its data. */
  private _structured(given: unknown, headers: Readonly<Record<string, string>>): ReadEvent {
    if (typeof given !== 'object' || given === null || Array.isArray(given)) {
      throw this._notEvent('a structured event is a JSON object');
    }
    const fields: Record<string, string> = {};
    let data: unknown = null;
    for (const [name, value] of Object.entries(given as Record<string, unknown>)) {
      if (name === 'data') {
        data = value;
      } else if (name === 'data_base64') {
        throw this._notEvent('data_base64 is not read: the data of a broker message is JSON');
      } else if (typeof value === 'string') {
        fields[name] = value;
      } else if (typeof value === 'number' || typeof value === 'boolean') {
        fields[name] = String(value);
      }
    }
    // The content type of the request is the event's envelope; the data is JSON.
    const rest = Object.fromEntries(
      Object.entries(headers).filter(([name]) => name !== 'content-type'),
    );
    return this._event(fields, JSON.stringify(data), rest);
  }

  /**
   * A broker message of an event's attributes and its data as JSON text.
   * @throws {DeveloperError} `leyyo.broker.not-cloud-event` without a required attribute.
   */
  private _event(
    fields: Readonly<Record<string, string>>,
    value: string,
    headers: Readonly<Record<string, string>>,
  ): ReadEvent {
    const { id, source, type, specversion, ...attributes } = fields;
    if (
      id === undefined ||
      source === undefined ||
      type === undefined ||
      specversion === undefined
    ) {
      throw this._notEvent('it misses id, source, type or specversion');
    }
    const version =
      attributes['dataversion'] ?? SCHEMA_VERSION.exec(attributes['dataschema'] ?? '')?.[1];
    const out: Record<string, string> = {};
    for (const [name, text] of Object.entries(headers)) {
      if (!name.startsWith(PREFIX)) {
        out[name] = text;
      }
    }
    for (const [name, text] of Object.entries(fields)) {
      out[`${PREFIX}${name}`] = text;
    }
    out['event-id'] = id;
    out['correlation-id'] ??= id;
    if (version !== undefined) {
      out['data-version'] = version;
    }
    out['content-type'] = 'application/json';
    return {
      event: { id, source, type, specversion, attributes },
      wire: { value, headers: out, messageId: id },
    };
  }

  /** The headers with names in lower case and lists joined. */
  private _headersOf(
    given: Readonly<Record<string, string | readonly string[] | undefined>>,
  ): Record<string, string> {
    const headers: Record<string, string> = {};
    for (const [name, value] of Object.entries(given)) {
      if (value !== undefined) {
        headers[name.toLowerCase()] = typeof value === 'string' ? value : value.join(', ');
      }
    }
    return headers;
  }

  /** The JSON of a body given as text or already parsed. */
  private _json(body: string | object | undefined): unknown {
    if (typeof body !== 'string') {
      return body;
    }
    try {
      return JSON.parse(body) as unknown;
    } catch {
      throw this._notEvent('the body is no JSON');
    }
  }

  private _notEvent(reason: string): DeveloperError {
    return new DeveloperError(
      'leyyo.broker.not-cloud-event',
      `The request carries no CloudEvent: ${reason}`,
      {
        reason,
        hint: 'The HTTP binding of CloudEvents 1.0 sends an event in binary mode (ce-id, ce-source, ce-type, ce-specversion headers, the data as the body), structured (application/cloudevents+json) or as a batch (application/cloudevents-batch+json).',
        fix: 'Point the trigger (Eventarc, Event Grid with the CloudEvents schema, a Knative trigger) at this route, or answer other requests on a route of their own.',
      },
    );
  }
}

/** The CloudEvents HTTP binding to the pushed listeners. */
export const cloudEventsHttp: CloudEventsHttp = new CloudEventsHttpImpl();
