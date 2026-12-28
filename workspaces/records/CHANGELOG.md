# Changelog

## 0.1.9 (2026-12-28)

one dead letter is listed, replayed or discarded by its id, on a driver whose broker shows a message without taking it (broker-642, broker-643)

## 0.1.8 (2026-12-28)

a failed open is an error of the broker with every driver, the library's error its cause (broker-644)

## 0.1.7 (2026-12-28)

leyyo build and leyyo extract in place of the build chain and leyyo gen (cli-1087); names of the core (common-2286)

## 0.1.6 (2026-12-28)

the leyyo files stand in src/leyyo/ and names are FQN.of (fil.2); the system files are the ones every repository shares (tol.3.1); every lint rule of leyyo is on

## 0.1.5 (2026-12-25)

brokerEvent.finishInTransaction: the event of a message is finished in the transaction of its handler

## 0.1.4 (2026-12-24)

broker: a copy of a finished event is acknowledged, one still being handled waits or is given back (broker-t594..t596)

## 0.1.3 (2026-12-24)

floors raised

## 0.1.2 (2026-12-23)

tests: the suite passes against the built packages (test:dist); internals read from the source only

## 0.1.1 (2026-12-23)

tests: real-run records in the remaining suites, a describe per server, targets that name the sandbox (site-33)

## 0.1.0 (2026-12-23)

broker: broker-records keeps the inbox of a consumer in a record store; ledgerSuite pins the ledger contract (broker-503)
