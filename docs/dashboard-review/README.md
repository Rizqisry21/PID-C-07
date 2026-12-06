# AquaGuard dashboard review

Open the [running dashboard](http://127.0.0.1:8088/). The screenshots use telemetry and historical data from the local pipeline.

## Before

| View | Desktop | Mobile |
| --- | --- | --- |
| Live control | [1440 px](before-live-1440.png) | [390 px](before-live-390.png) |
| Operations history | [1440 px](before-history-1440.png) | [390 px](before-history-390.png) |

## After

| View | Desktop | Mobile |
| --- | --- | --- |
| Station overview | [1440 px](after-overview-1440.png) | [390 px](after-overview-390.png) |
| Pump monitoring | [1440 px](after-pumps-1440.png) | [390 px](after-pumps-390.png) |
| Alerts and events | [1440 px](after-alerts-1440.png) | [390 px](after-alerts-390.png) |
| Historical analysis | [1440 px](after-history-1440.png) | [390 px](after-history-390.png) |
| Data quality | [1440 px](after-quality-1440.png) | [390 px](after-quality-390.png) |

The station overview was also captured at [1280 px](after-overview-1280.png) and [768 px](after-overview-768.png).

## Final polish

| View | Desktop | Mobile |
| --- | --- | --- |
| Station overview | [1440 px](final-overview-1440.png) | [390 px](final-overview-390.png) |
| Pump monitoring | [1440 px](final-pumps-1440.png) | [390 px](final-pumps-390.png) |
| Alerts and events | [1440 px](final-alerts-1440.png) | [390 px](final-alerts-390.png) |
| Historical analysis | [1440 px](final-history-1440.png) | [390 px](final-history-390.png) |
| Data quality | [1440 px](final-quality-1440.png) | [390 px](final-quality-390.png) |

Compact KPI cards, chart axes, donut, and rows give the readings more space. Chart tooltips show UTC and sample coverage, with arrow-key navigation. The overview adds discharge and motor temperature on wide screens. The full pump table carries both fields at every width.

## Design decisions

- TeamHub guided the typography, spacing, light surfaces, and restrained teal and sage accents. AquaGuard’s mockup guided the sidebar, summary row, and asymmetric monitoring grid.
- The overview uses the latest loaded UTC day for availability and the recent measured windows for flow and current. The pump view shows pressure from the latest aligned readings.
- The five views share the same panel, filter, table, and status styles. DM Sans is served locally with its license. The overview table fits on mobile. The full pump table scrolls horizontally with the pump ID pinned.

## Verification

- Chrome checked all five views at 1440, 1280, 768, and 390 px. The second layout pass fixed the wrapped tablet navigation, the clipped history ranking, and the overview table on mobile.
- Live refresh advanced the event time and preserved keyboard focus. The trend, pump, and alarm filters worked against actual telemetry. The warehouse selector sent the selected dataset to the existing endpoint. One warehouse dataset was available for that check.
- Loading, stale readings, temporary API failures, and recovery were exercised in the browser. The dashboard made zero third-party requests.
- The W3 regression matched 20 Kafka payloads and a full 600-second Spark window. The W5 verifier confirmed 840 warehouse facts and replayed both signature alerts at their recorded times.

## Phase 3.6 reference-driven redesign

The baseline was captured from the running pre-change dashboard. Both sets use live telemetry and loaded warehouse data, so the values and dates can differ between captures.

| View | Desktop before | Desktop after | Mobile before | Mobile after |
| --- | --- | --- | --- | --- |
| Station overview | [1440 px](phase-36-before-overview-1440.png) | [1440 px](phase-36-after-overview-1440.png) | [390 px](phase-36-before-overview-390.png) | [390 px](phase-36-after-overview-390.png) |
| Pump monitoring | [1440 px](phase-36-before-pumps-1440.png) | [1440 px](phase-36-after-pumps-1440.png) | [390 px](phase-36-before-pumps-390.png) | [390 px](phase-36-after-pumps-390.png) |
| Alerts and events | [1440 px](phase-36-before-alerts-1440.png) | [1440 px](phase-36-after-alerts-1440.png) | [390 px](phase-36-before-alerts-390.png) | [390 px](phase-36-after-alerts-390.png) |
| Historical analysis | [1440 px](final-history-1440.png) | [1440 px](phase-36-after-history-1440.png) | [390 px](final-history-390.png) | [390 px](phase-36-after-history-390.png) |
| Data quality | [1440 px](phase-36-before-quality-1440.png) | [1440 px](phase-36-after-quality-1440.png) | [390 px](phase-36-before-quality-390.png) | [390 px](phase-36-after-quality-390.png) |

### Reference and iterations

- **Performance** informed the hierarchy between the chart, a compact ranking, and a full-width ledger. **Payroll** informed the compact number-led panels, aligned tables, and understated comparison bars. **Employee Details** informed independent lanes, small teal controls, and a selective lime highlight for the lead reading.
- The first Overview render replaced four equal KPI cards and the standalone ring with a grouped station condition panel and five status segments. The first review at 1440, 768, and 390 px exposed the gap above recent alerts and gave the trend the same weight as the latest reading. The next render paired alerts with station condition and introduced a one-minute mean, a partial-window endpoint, and a positional tooltip guide.
- The second review exposed the long mobile header and weak distinction between an event and its lifecycle. The next render tightened mobile spacing, moved lifecycle onto the timeline, and made the partial mean explicit. Inspection of the remaining views led to fixed alignment for comparison bars and a text highlight for availability drops with unplanned downtime.
- Live and archived alarms occupy separate timelines. Opening and clearing times appear when the source provides them. The archive supplies opening times and types. The desktop alert canvas is sparse when the two real demo alarms are the only entries. On phones, the full Pump monitoring table scrolls with the pump ID pinned so pressure and temperature remain readable.

### Validation

- Inspected rendered desktop, tablet, and mobile screenshots. The final Chrome run passed 35 view and width combinations from 320 to 1440 px, including keyboard and pointer tooltips, live refresh, focus retention, dataset and alarm filters, and recovery from blocked API requests.
- W3 matched 20 Kafka payloads and six aggregation targets across both windows, including a full 600-second window. W5 checked 840 hourly warehouse facts and the event times of two live signature alerts against replay.

Phase 3.6 awaits visual approval.
