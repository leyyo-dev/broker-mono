// The shared tests of the broker packages. They need Vitest, so they live in this test-only
// package (a dev dependency); the fakes that need no Vitest stay in `@leyyo/broker/testing`.
import './leyyo/guard.ts';

export { brokerSuite, type BrokerSuiteFactory, type BrokerSuiteTarget } from './suite.ts';
export {
  ledgerSuite,
  type LedgerSuiteFactory,
  type LedgerSuiteOptions,
  type LedgerSuiteTarget,
} from './ledger-suite.ts';
