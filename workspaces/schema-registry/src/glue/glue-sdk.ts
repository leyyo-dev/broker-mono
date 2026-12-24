import { DeveloperError } from '@leyyo/core';
import type * as Glue from '@aws-sdk/client-glue';

/**
 * The module of the AWS SDK for Glue, loaded on its first use (the first call of the registry), as
 * `@leyyo/broker-aws` loads its own.
 */
interface GlueSdk {
  /**
   * `@aws-sdk/client-glue`.
   * @throws {DeveloperError} `leyyo.broker.schema.no-library` when it is not installed.
   */
  glue(): Promise<typeof Glue>;
}

class GlueSdkImpl implements GlueSdk {
  private _glue: Promise<typeof Glue> | undefined;

  glue(): Promise<typeof Glue> {
    this._glue ??= import('@aws-sdk/client-glue').catch((e: unknown) => {
      this._glue = undefined;
      throw new DeveloperError(
        'leyyo.broker.schema.no-library',
        'The AWS Glue Schema Registry needs the package @aws-sdk/client-glue',
        {
          package: '@aws-sdk/client-glue',
          error: e instanceof Error ? e.name : typeof e,
          hint: '@aws-sdk/client-glue is an optional peer of @leyyo/broker-schema-registry: only a service whose registry is AWS Glue loads it.',
          fix: 'npm install @aws-sdk/client-glue@^3.1197.0',
        },
      );
    });
    return this._glue;
  }
}

/** The module of the AWS SDK for Glue, loaded on its first use. */
export const glueSdk: GlueSdk = new GlueSdkImpl();
