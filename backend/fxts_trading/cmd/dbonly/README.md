# A1 DB-only calibration

Run from `backend/fxts_trading`. Set `DBONLY_DATABASE_URL` to a disposable
PostgreSQL database on the experiment DB host. Use the same PostgreSQL settings
as A1 and keep other workloads off that instance while calibrating. This tool
applies the Trading schema and creates benchmark accounts and positions. It
does not clean up existing or generated rows. Start each candidate rate from
the same fresh database template.

```sh
go build -o dbonly ./cmd/dbonly
./dbonly -rate 500 > dbonly-500.json
```

Defaults are 5,000 accounts, six workers, up to 100 commands or 5 ms per scheduled
batch, 30 seconds of traffic before measurement, and a 120-second window. The
tool uses fixed EURUSD pricing and approximately equal numbers of opens and
closes. It calls Trading's PostgreSQL account/open/close methods directly, so
broker queues, Risk, quote replay, and result publication are outside its scope.

Exit status 0 means the in-window commit rate reached at least 99% of the target
with all submitted commands committed and no refusals. Exit status 2 means the
rate failed that screen, and status 1 means the tool could not run. Late commits
are included in total commits but excluded from in-window throughput.
`max_schedule_lag_ns` shows the worst delay in submitting a scheduled batch.

Bracket the first failing rate with a stepped sweep, then rerun the nearby
passing candidate rates. Require repeatable results without growing queue lag
or resource contention before adopting the highest passing rate. Use 20%, 50%,
and 80% of that calibrated rate for formal A1.
