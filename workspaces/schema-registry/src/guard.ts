import { packageGuard } from '@leyyo/core';

// Imported first by index.ts: a second copy of the package fails here, before it is used.
packageGuard.register('@leyyo/broker-schema-registry', import.meta.url);
