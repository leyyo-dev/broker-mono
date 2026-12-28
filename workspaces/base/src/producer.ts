import {
  builtin,
  connections,
  container as globalContainer,
  defineEndpoint,
  defineHost,
  DeveloperError,
  parseInput,
  registry,
  stereotypes,
  type AnyClass,
  type Container,
  type IoOptions,
  messagingPolicyTool,
  type MessagingTarget,
  type TypeInput,
  type UniversalDecorator,
  typeRecords,
} from '@leyyo/core';
import { BROKER_DEFAULT_NAME, type PublishInput } from './base.ts';
import { checkedInputs } from './checked-inputs.ts';
import type { BrokerPublishedEvent } from './payload-check.ts';
import { brokers } from './pool.ts';
import { brokerRelay } from './relay.ts';
import { FQN } from './leyyo/namespace.ts';

/** Options of `@Producer`. */
export interface ProducerOptions {
  /** The broker it publishes to; `main` when left out. */
  readonly broker?: string;
}

/** Options of `@Publish`. */
export interface PublishSpec {
  /** The topic, by name or by its policy. */
  readonly topic: MessagingTarget;
  /** The version of the payload's shape; 1 by default. */
  readonly dataVersion?: number;
}

/** What a caller of a producer method may add to a message. */
export interface ProduceOptions {
  /** Messages with the same key keep their order. */
  readonly key?: string;
  /** Own headers; the names of `RESERVED_HEADERS` are written by the broker. */
  readonly headers?: Readonly<Record<string, string>>;
  /**
   * The time after which the message is not run anymore (`PublishInput.deadline`): a `Date` or
   * epoch milliseconds, given for this message; never taken from the deadline of the call.
   */
  readonly deadline?: Date | number;
}

declare module '@leyyo/core' {
  interface StereotypeMap {
    producer: true;
  }
}

// The registry is global and tests load the package again, so it is defined once.
if (!stereotypes.has('producer')) {
  stereotypes.define('producer', {
    description: 'A class that publishes events to a broker',
    suffix: 'producer',
    overrides: ['service', 'host'],
  });
}

const producerDef = builtin(FQN.of('Producer'), () =>
  defineHost<ProducerOptions | undefined>({
    fqn: FQN.of('Producer'),
    context: 'event-publisher',
    stereotype: 'producer',
  }),
);

const publishDef = builtin(FQN.of('Publish'), () =>
  defineEndpoint<PublishSpec>({
    fqn: FQN.of('Publish'),
    context: 'event-publisher',
    validate: ({ dataVersion }) => {
      if (dataVersion !== undefined && (!Number.isSafeInteger(dataVersion) || dataVersion < 1)) {
        throw new DeveloperError(
          'leyyo.broker.invalid-data-version',
          'A data version is a positive integer',
          {
            dataVersion,
            hint: 'The data version tells consumers which shape the payload has; it starts at 1 and grows with each breaking change.',
            fix: "Give a whole number of 1 or more: @Publish('orders.order-created', { dataVersion: 2 }), or leave it out for 1.",
          },
        );
      }
    },
  }),
);

/**
 * Makes the `@Publish` methods of a class publish their data, the event side of a remote: the
 * data goes through `@Input`, then to the broker. The class is injectable.
 * ```ts
 * @Producer()
 * export class OrderProducer {
 *   @Publish('orders.order-created')
 *   @Input(OrderCreatedDto)
 *   created(data: OrderCreatedDto, options?: ProduceOptions): Promise<void> {
 *     return published(data, options);
 *   }
 * }
 * ```
 */
export const Producer = producerDef.factory(
  (options?: ProducerOptions): UniversalDecorator<'class'> =>
    (value, context) => {
      producerDef.decorate(options)(value, context);
      context.addInitializer(function (this: unknown) {
        install(this as AnyClass, options ?? {});
      });
    },
);

/**
 * A method of a `@Producer` that publishes its first argument to the topic; the second argument
 * takes the key and the headers (`ProduceOptions`). Its body is replaced;
 * write `return published(data, options)`. The topic may be given by its policy
 * (`@Publish(OrderCreated)`); the producer is declared at bootstrap, and a service outside the
 * policy's writers is refused then.
 */
export const Publish = publishDef.factory(
  (topic: MessagingTarget, options: { dataVersion?: number } = {}) =>
    publishDef.decorate({ ...options, topic }),
);

/** The producers of the process. */
export interface ProducerPool {
  /**
   * Declares the topic of every `@Publish` method to its broker, so the central application
   * learns of the producers at start. Only the `@Producer` classes of `container` (the global one
   * by default) are declared, so an application with its own `classes` declares only its own.
   * `BrokerHost` calls it at bootstrap, after the brokers open, with the container of the
   * application.
   * With `broker`, only the producers of the broker of that name are declared: the host declares
   * broker by broker, those of a broker attached after its bootstrap hook as it is attached
   * (record-39).
   * @throws {DeveloperError} `leyyo.broker.not-found`, `leyyo.core.messaging.not-allowed`.
   */
  declare(container?: Container, broker?: string): void;
  /**
   * The names of the brokers the `@Producer` classes of `container` (the global one by default)
   * publish to (`main` without one), attached or not, each once.
   */
  brokers(container?: Container): readonly string[];
  /**
   * The events the `@Publish` methods of the `@Producer` classes of `container` (the global one by
   * default) declare: the topic, the data version and the type of the payload (`@Input`, else the
   * method's recorded input), for what describes or registers them, such as a schema registry
   * (broker-11). An event several methods publish is listed once per method. The broker is the
   * name the producer gives (`main` without one), attached or not.
   */
  events(container?: Container): readonly BrokerPublishedEvent[];
}

class ProducerPoolImpl implements ProducerPool {
  declare(container: Container = globalContainer, only?: string): void {
    for (const cls of container.classesBy(producerDef)) {
      if (only !== undefined && this._brokerOf(cls) !== only) {
        continue;
      }
      const [host] = registry.decoratorsOf(cls, { def: producerDef });
      const broker = brokers.get((host?.options as ProducerOptions | undefined)?.broker);
      // The class publishes to the broker (`usedBy` of /infra/ready).
      connections.find('broker', broker.name)?.use(cls.name);
      for (const entry of registry.decoratorsOf(cls, { def: publishDef })) {
        broker.declare((entry.options as PublishSpec).topic);
      }
    }
  }

  brokers(container: Container = globalContainer): readonly string[] {
    return [...new Set(container.classesBy(producerDef).map((cls) => this._brokerOf(cls)))];
  }

  /** The name of the broker a `@Producer` class publishes to; `main` without one. */
  private _brokerOf(cls: AnyClass): string {
    const [host] = registry.decoratorsOf(cls, { def: producerDef });
    return (host?.options as ProducerOptions | undefined)?.broker ?? BROKER_DEFAULT_NAME;
  }

  events(container: Container = globalContainer): readonly BrokerPublishedEvent[] {
    const inputDef = registry.find('leyyo.core.Input');
    const out: BrokerPublishedEvent[] = [];
    for (const cls of container.classesBy(producerDef)) {
      const [host] = registry.decoratorsOf(cls, { def: producerDef });
      const broker = (host?.options as ProducerOptions | undefined)?.broker ?? BROKER_DEFAULT_NAME;
      for (const entry of registry.decoratorsOf(cls, { def: publishDef })) {
        const member = entry.member ?? '';
        const spec = entry.options as PublishSpec;
        const [input] =
          inputDef === undefined ? [] : registry.decoratorsOf(cls, { def: inputDef, member });
        const given = (input?.options as IoOptions | undefined)?.type;
        // As the publishing method checks its data: `@Input`, else the recorded input.
        const recorded =
          given === undefined ? typeRecords.signatureOf(cls, member)?.input : undefined;
        const type: TypeInput | undefined =
          given ?? (recorded === 'void' || recorded === 'undefined' ? undefined : recorded);
        out.push({
          broker,
          topic: messagingPolicyTool.nameOf(spec.topic),
          dataVersion: spec.dataVersion ?? 1,
          type,
          source: `${cls.name}.${member}`,
        });
      }
    }
    return out;
  }
}

/** The producers of the process. */
export const producers: ProducerPool = new ProducerPoolImpl();

/**
 * The body of a `@Publish` method, replaced by `@Producer`; it takes the method's arguments, so
 * none of them is unused.
 * @throws {DeveloperError} `leyyo.broker.not-a-producer` when it runs: the class has no `@Producer`.
 */
export function published(...call: unknown[]): Promise<void> {
  throw new DeveloperError(
    'leyyo.broker.not-a-producer',
    'A @Publish method runs only in a @Producer class',
    {
      args: call.length,
      hint: '@Producer replaces the body of every @Publish method; without it the placeholder body runs.',
      fix: "Add @Producer() (or @Producer({ broker: 'events' })) to the class that has the @Publish methods.",
    },
  );
}

/**
 * Writes the publishing method of every `@Publish` member.
 * @throws {DeveloperError} `leyyo.broker.no-publish` when the class has none.
 */
function install(cls: AnyClass, options: ProducerOptions): void {
  const entries = registry.decoratorsOf(cls, { def: publishDef });
  if (entries.length === 0) {
    throw new DeveloperError(
      'leyyo.broker.no-publish',
      `@Producer ${cls.name} has no @Publish methods`,
      {
        target: cls.name,
        hint: 'A @Producer class publishes only through its @Publish methods; one without them publishes nothing.',
        fix: `Add a method to ${cls.name}: @Publish('orders.order-created') created(data: OrderCreatedDto, options?: ProduceOptions) { return published(data, options); }, or remove @Producer.`,
      },
    );
  }
  const inputDef = registry.find('leyyo.core.Input');
  const proto = cls.prototype as Record<string, unknown>;
  for (const entry of entries) {
    const member = entry.member ?? '';
    const spec = entry.options as PublishSpec;
    const [input] =
      inputDef === undefined ? [] : registry.decoratorsOf(cls, { def: inputDef, member });
    const given = (input?.options as IoOptions | undefined)?.type;
    // Without @Input the data is checked against the method's recorded input (types.json of
    // leyyo extract), as the receiver of the same type checks it; the record is read at the first send.
    let recorded: string | undefined | null = null;
    const typeOf = (): TypeInput | undefined => {
      if (given === undefined && recorded === null) {
        const input = typeRecords.signatureOf(cls, member)?.input;
        recorded = input === 'void' || input === 'undefined' ? undefined : input;
      }
      return given ?? recorded ?? undefined;
    };
    Object.defineProperty(proto, member, {
      value: async (data: unknown, produce: ProduceOptions = {}): Promise<void> => {
        const type = typeOf();
        const built: PublishInput = {
          data: type === undefined ? data : parseInput(data, type),
          ...(spec.dataVersion === undefined ? {} : { dataVersion: spec.dataVersion }),
          ...(produce.key === undefined ? {} : { key: produce.key }),
          ...(produce.headers === undefined ? {} : { headers: produce.headers }),
          ...(produce.deadline === undefined ? {} : { deadline: produce.deadline }),
        };
        // The broker writes the message in this same turn, before anything else runs, so a
        // payload check of the same type need not check the data again (broker-11). An isolated
        // worker's input crosses as a copy: the main thread knows nothing of the mark.
        const input = type === undefined ? built : checkedInputs.mark(built, type);
        // An isolated worker has no broker of its own: the main thread publishes (common-1463).
        if (brokerRelay.isActive) {
          await brokerRelay.publish(options.broker, spec.topic, [input], false);
          return;
        }
        await brokers.get(options.broker).publish(spec.topic, input);
      },
      writable: true,
      configurable: true,
    });
  }
}
