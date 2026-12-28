import {
  Config,
  Field,
  Sealed,
  Secret,
  TransportInsecureConfig,
  type TransportInsecure,
} from '@leyyo/core';
import type { BrokerOptions } from '@leyyo/broker';
import type { TokenCredential } from '@azure/service-bus';
import { azureCredentials, type AzureCredentialsOptions } from '@leyyo/cloud-azure';
import { FQN } from '../leyyo/namespace.ts';

/** The FQN of `BrokerAzureConfig`, its token in `.configure(...)`. */
export const BROKER_AZURE_CONFIG = FQN.of('BrokerAzureConfig');

/**
 * The options of an Azure Service Bus broker, as its config carries them: a connection string, or
 * a namespace with the Entra ID credentials of `@leyyo/cloud-azure` (`DefaultAzureCredential`
 * without a source). A credential object comes only from code (`BrokerAzureOptions`).
 */
export interface BrokerAzureConf extends BrokerOptions, AzureCredentialsOptions {
  /** The connection string of the namespace. */
  readonly connectionString?: string | undefined;
  /**
   * The namespace, e.g. `acme.servicebus.windows.net`, instead of a string: with `credential` or
   * the Entra ID options.
   */
  readonly namespace?: string | undefined;
  /**
   * Another connection string for creating topics and subscriptions, when it differs from the
   * one for messages (the emulator answers them on another port).
   */
  readonly adminConnectionString?: string | undefined;
  /** Sessions (or, without sessions, messages) a consumer works on at once; 1 when missing. */
  readonly concurrency?: number | undefined;
  /**
   * Sessions: a message's key is its session (the topic without a key), so messages of one key keep
   * their order, as the broker promises; true when missing. `false` gives more throughput, no order.
   */
  readonly sessions?: boolean | undefined;
  /**
   * The exception from the transport policy of `@leyyo/core` (common-1660): a connection string
   * with `UseDevelopmentEmulator` (the emulator: AMQP and HTTP without TLS) goes to loopback only,
   * unless the broker has `insecure: { reason }`. The reason is required in `staging` and
   * `production`.
   */
  readonly insecure?: TransportInsecure | undefined;
}

/** The options of an Azure Service Bus broker: those of the config and a credential object. */
export interface BrokerAzureOptions extends BrokerAzureConf {
  /** The credential of `namespace`, e.g. a `DefaultAzureCredential` of `@azure/identity`. */
  readonly credential?: TokenCredential | undefined;
}

/**
 * The config of an Azure Service Bus broker, `BROKER_AZURE_*`, read only when a broker uses it
 * (`.configure(BROKER_AZURE_CONFIG)`). The Azure library reads no environment variable of its own,
 * and the connection strings are secrets, so there are no aliases. The Entra ID fields come from
 * `@leyyo/cloud-azure` (`_TENANT_ID`, `_CLIENT_ID`, `_CLIENT_SECRET`, `_CLIENT_CERTIFICATE_PATH`,
 * `_CLIENT_CERTIFICATE_PASSWORD`, `_FEDERATED_TOKEN_FILE`, `_MANAGED_IDENTITY_CLIENT_ID`,
 * `_AUTHORITY_HOST`), used with `_NAMESPACE`; never together with a connection string.
 */
@Config(BROKER_AZURE_CONFIG, { prefix: 'BROKER_AZURE', onDemand: true })
export class BrokerAzureConfig
  extends azureCredentials.fieldsOf(Object)
  implements BrokerAzureConf
{
  /** `BROKER_AZURE_CONNECTION_STRING`: the connection string of the namespace. */
  @Field('leyyo.core.PlainText | undefined')
  @Secret()
  @Sealed()
  connectionString: string | undefined;
  /** `BROKER_AZURE_NAMESPACE`: the namespace; with the Entra ID options or a credential of the code. */
  @Field('leyyo.core.PlainText | undefined')
  @Sealed()
  namespace: string | undefined;
  /** `BROKER_AZURE_ADMIN_CONNECTION_STRING`: the connection string for topics and subscriptions. */
  @Field('leyyo.core.PlainText | undefined')
  @Secret()
  @Sealed()
  adminConnectionString: string | undefined;
  /** `BROKER_AZURE_CONCURRENCY`: sessions or messages a consumer works on at once; 1 when missing. */
  @Field('leyyo.core.Integer | undefined')
  concurrency: number | undefined;
  /** `BROKER_AZURE_SESSIONS`: messages of one key keep their order; true when missing. */
  @Field('boolean | undefined')
  @Sealed()
  sessions: boolean | undefined;
  /** `BROKER_AZURE_RETRIES`: tries of a failed message before the dead letters; 3 when missing. */
  @Field('leyyo.core.Integer | undefined')
  retries: number | undefined;
  /** `BROKER_AZURE_RETRY_DELAY_MS`: the wait before the first new try; 1000 when missing. */
  @Field('leyyo.core.Integer | undefined')
  retryDelayMs: number | undefined;
  /** `BROKER_AZURE_RETRY_MAX_DELAY_MS`: the longest wait between two tries; 30000 when missing. */
  @Field('leyyo.core.Integer | undefined')
  retryMaxDelayMs: number | undefined;
  /** `BROKER_AZURE_HANDLER_TIMEOUT_MS`: how long one try of a handler may take; 60000 when missing. */
  @Field('leyyo.core.Integer | undefined')
  handlerTimeoutMs: number | undefined;
  /** `BROKER_AZURE_HANDLER_GRACE_MS`: how long a timed-out handler may take to end; 5 % of the timeout (at least 1000) when missing. */
  @Field('leyyo.core.Integer | undefined')
  handlerGraceMs: number | undefined;
  /**
   * `BROKER_AZURE_EVENT_LEDGER`: the name of the cache connection of `@leyyo/cache` that keeps the
   * events its listeners finished, so a second message of an event is dropped on every pod;
   * `BROKER_EVENT_LEDGER` when missing, else the memory of the process (one pod only).
   */
  @Field('leyyo.core.PlainText | undefined')
  @Sealed()
  eventLedger: string | undefined;
  /**
   * `BROKER_AZURE_EVENT_WINDOW_MS`: how long a finished event is remembered; 86400000 (24 hours)
   * when missing, 0 turns the drop off.
   */
  @Field('leyyo.core.Integer | undefined')
  eventWindowMs: number | undefined;
  /** `BROKER_AZURE_CALL_TIMEOUT_MS`: the longest one call of the broker may take; 120000 when missing, 0 turns it off. */
  @Field('leyyo.core.Integer | undefined')
  callTimeoutMs: number | undefined;
  /** `BROKER_AZURE_MAX_TOPICS`: the most topics the broker keeps clients and markers for; 1000 when missing. */
  @Field('leyyo.core.Integer | undefined')
  maxTopics: number | undefined;
  /**
   * `BROKER_AZURE_IS_BAGGAGE_TRUSTED`: listeners read the `baggage` header. The connection's own
   * setting wins; without one `PROPAGATION_TRUSTED_KINDS` of `@leyyo/core` decides (none by
   * default).
   */
  @Field('boolean | undefined')
  isBaggageTrusted: boolean | undefined;
  /**
   * `BROKER_AZURE_EAGER`: the broker opens at start also without listeners; off when missing (it
   * opens on its first publish). `BROKER_EAGER` wins over it.
   */
  @Field('boolean | undefined')
  eager: boolean | undefined;
  /**
   * `BROKER_AZURE_LISTENERS`: `off` holds its listeners back at start until `listeners.start(...)`;
   * on when missing. `BROKER_LISTENERS` wins over it.
   */
  @Field('boolean | undefined')
  listeners: boolean | undefined;
  /** `BROKER_AZURE_INSECURE_REASON`: the exception from the transport policy, with its reason. */
  @Field(TransportInsecureConfig)
  @Sealed()
  insecure!: TransportInsecureConfig;
}
