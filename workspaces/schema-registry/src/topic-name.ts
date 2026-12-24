/**
 * The names a schema takes from its topic. The name of the DTO's class is never one of them: a
 * renamed class would be another schema.
 */
export interface TopicName {
  /** The record of the payload: the last segment, `orders.order-created` -> `OrderCreated`. */
  recordOf(topic: string): string;
  /** The Avro namespace or Protobuf package: the segments before it; empty for a topic of one. */
  namespaceOf(topic: string): string;
}

class TopicNameImpl implements TopicName {
  recordOf(topic: string): string {
    const words = (topic.split('.').pop() ?? '').split(/[^A-Za-z0-9]+/).filter((w) => w !== '');
    return this._valid(words.map((w) => w.charAt(0).toUpperCase() + w.slice(1)).join(''));
  }

  namespaceOf(topic: string): string {
    return topic
      .split('.')
      .slice(0, -1)
      .map((s) => this._valid(s.replaceAll(/[^A-Za-z0-9_]/g, '_')))
      .join('.');
  }

  /** A name begins with a letter or `_`. */
  private _valid(name: string): string {
    return /^[A-Za-z_]/.test(name) ? name : `_${name}`;
  }
}

/** The names a schema takes from its topic. */
export const topicName: TopicName = new TopicNameImpl();
