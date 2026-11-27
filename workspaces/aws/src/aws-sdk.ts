import type * as Sns from '@aws-sdk/client-sns';
import type * as Sqs from '@aws-sdk/client-sqs';

/**
 * The modules of the AWS SDK, loaded on their first use (when the broker opens): an application
 * whose broker never opens never loads them.
 */
interface AwsSdk {
  /** `@aws-sdk/client-sns`. */
  sns(): Promise<typeof Sns>;
  /** `@aws-sdk/client-sqs`. */
  sqs(): Promise<typeof Sqs>;
}

class AwsSdkImpl implements AwsSdk {
  private _sns: Promise<typeof Sns> | undefined;
  private _sqs: Promise<typeof Sqs> | undefined;

  sns(): Promise<typeof Sns> {
    this._sns ??= import('@aws-sdk/client-sns');
    return this._sns;
  }

  sqs(): Promise<typeof Sqs> {
    this._sqs ??= import('@aws-sdk/client-sqs');
    return this._sqs;
  }
}

/** The modules of the AWS SDK, loaded on their first use. */
export const awsSdk: AwsSdk = new AwsSdkImpl();
