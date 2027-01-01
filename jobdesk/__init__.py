"""Scheduled jobs, run like a fund's batch desk: on exchange calendars, in order, with deadlines and a record of everything.

    spec.py       what a job is; `SOPHIE_HOME/jobs/jobs.json`, read, checked and written
    calendars.py  when a job is due: trading days, month ends, T+1, half days, plain days, cron
    store.py      `SOPHIE_HOME/jobs/jobs.sqlite`: what was due, every attempt, and an event log that only grows
    desk.py       the scheduler (APScheduler): one desk per SOPHIE home runs; starts, retries, orders, alerts
    worker.py     runs one attempt in its own process, so restarting the desk never ends a job
    control.py    save, run, stop, hold, release, remove: shared by the tools, `/jobs` and `sophie jobs`
    report.py     the board and a job's card, shared by every place that shows them
    server.py     the service (`python -m jobdesk serve`, at logon): the desk, its local API, a restart on new code
    util.py       files, locks, the environment of a job, Telegram alerts (standard library)
    cli.py        `python -m jobdesk`: the board, a job, its log, save, run, stop, hold, release, remove, serve

No job lives in this repo: they are the user's, in their own jobs.json."""
