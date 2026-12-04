# Known Issues — Step SLA Service

Known limits of this service that are not planned for a fix, and one in the Matcher Service that comes
from the same late-arriving events. Each one says when it happens, what you see, and why it stays.

## 1. A late-arriving event does not change an SLA verdict

**What happens.** This service judges a deadline when it falls. It uses only the events recorded by
then. If a step's event arrives after the step's missed date, the step stays `MISSED`. This is true
even when the event's clinical time shows the work was done before the missed date, or even on time.

**Example.**

- Vitals are due at 10:00. They count as missed at 12:00.
- A nurse takes the vitals at 11:00, at a facility that is offline.
- At 10:00 no event has arrived, so the step becomes `OVERDUE`.
- At 12:00 still no event has arrived, so the step becomes `MISSED`.
- The facility comes back online. The event is delivered the next day.
- The step is now completed, with `completed_at` = 11:00. Its `sla_status` stays `MISSED`.

The same happens if the vitals were taken at 09:50, before the due date. The step still stays `MISSED`.

**When it happens.** Whenever an event reaches the Matcher Service after the step's deadlines have
passed:

- a facility that was offline, and sends its events later;
- an Event Replay: events published again after a fix;
- a back-fill of historical events.

For a replay or back-fill you run yourself, stop this service first. Start it again once the Matcher
Service has caught up. See
[Architecture — Operational prerequisite](architecture-overview.md#operational-prerequisite--event-replay).
An offline facility cannot be handled that way.

**What you see.**

- The step is completed, and its `completed_at` is before the missed date. But its `sla_status` is
  `MISSED`.
- Reports count the step as missed.
- If the work was on time, Matcher writes a `MET_CONDITION_REACHED` row. This service does not write
  `MET` over `MISSED`, so the row is consumed and counted in `cce.sla.transitions.skipped`.

**Why it stays.** A fix was considered: revise the verdict from the event's clinical time. It was set
aside. This is a corner case, and the fix would add a second way for a verdict to change.

## 2. Alerts are not recalled

**What happens.** A step judged as in issue 1 keeps its `OVERDUE` and `MISSED` deviations. The
intelligence alerts those deviations raised also stand. Nothing is withdrawn, and nothing is recalled.

**Example.** In the vitals example above, the step has an `OVERDUE` deviation from 10:00 and a `MISSED`
deviation from 12:00. If the protocol raises an alert on a missed step, a care worker got that alert at
12:00. The event that arrives the next day does not remove the deviations. It does not cancel or
correct the alert either.

**What you see.** The deviations stay in `deviation` and in analytics. Their alerts stay in
`intelligence_event_log`, and are not followed by any correction.

## 3. Order violations follow the order events reach CCE (Matcher Service)

**What happens.** The Matcher Service records an `ORDER_VIOLATION` when a step is completed while a step
that must come first is still outstanding. It decides at once, from the order the events reached CCE.
It does not compare clinical times. The earlier step's event may come much later, or never, and the
violation cannot wait for it.

This has two effects:

- Steps done in the right order, but delivered the other way round, get a violation. It stays.
- Steps done out of order, but delivered in the right order, get no violation.

**Example 1: a false violation that stays.**

- Vitals must come before the review.
- A nurse takes the vitals at 09:00. The doctor does the review at 09:05.
- The review's event is delivered first. The vitals are still outstanding, so Matcher records an
  `ORDER_VIOLATION` on the review, naming the vitals.
- The vitals' event is delivered later. Its clinical time, 09:00, shows the vitals were taken first.
- The `ORDER_VIOLATION` stays, and so does any alert it raised.

**Example 2: a violation that is not seen.**

- The doctor does the review at 09:05. A nurse takes the vitals at 09:10, after the review.
- The vitals' event is delivered first, then the review's.
- When the review arrives, the vitals are already completed. No `ORDER_VIOLATION` is recorded.

**When it happens.** When events are not delivered in the order the work was done: an offline facility,
a replay or back-fill, or two systems sending at different speeds. When events arrive in the order the
work was done, the result is right.

**What you see.** An `ORDER_VIOLATION`, and its alert, on steps done in the right order (example 1). No
`ORDER_VIOLATION` on steps done out of order (example 2).

**Why it stays.** Judging order by clinical time was tried and set aside. A violation must be raised when
the later step's event arrives, and the earlier step's clinical time is not known then. Withdrawing a
violation later was set aside together with issue 1, because both would let a recorded deviation be
taken back.
