import {
  BrokerInboxRecords,
  type BrokerInboxRecordsOptions,
  type RecordsEventLedger,
} from '@leyyo/broker-records';

let made = 0;

/**
 * A records ledger made through the setup of the package (its factory is internal, so the tests
 * run on the built package too), attached to a broker name of its own that no test uses.
 */
export function recordsLedgerOf(options: BrokerInboxRecordsOptions): RecordsEventLedger {
  made++;
  return BrokerInboxRecords.create(`inbox-test-${String(made)}`)
    .configure(options)
    .attach();
}
