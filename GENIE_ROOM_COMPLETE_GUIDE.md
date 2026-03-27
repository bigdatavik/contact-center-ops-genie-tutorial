# Contact Center Operations & SLAs - Complete Configuration Guide

This guide provides everything needed to configure and optimize your Contact Center Operations Genie room for **operational analytics**: queues, routing/skills, channels, interval-level volume, ASA, abandon rate, service level, and handle-time patterns.

---

## Contact Center Operations Analysis

Use this room to analyze:

| Area | What to analyze | Key tables / joins |
|------|-----------------|--------------------|
| **Operations** | Queue volume, interval trends, peak analysis | interval_metrics, queues |
| **WFM** | Staffing efficiency, intraday patterns | interval_metrics (by hour/day) |
| **Service Levels** | ASA, abandon rate, SL %, handle time distributions | interval_metrics, interactions, sla_targets |
| **Capacity Planning** | Channel mix, volume forecasting | interval_metrics (by channel) |
| **Vendor Oversight** | Site/vendor SLA compliance, comparative analysis | interval_metrics, sites |

The **One_Notebook_Genie_Room_Setup** notebook creates the Genie space with **joins** (fact tables → dimension tables), **SQL snippets** (filters, dimensions, measures), **example question/SQL pairs**, and **benchmarks** so the UI and natural-language SQL work correctly. Re-run the notebook to re-apply these if you change catalog/schema.

---

## Table Definitions & Descriptions

### 1. queues
**Purpose:** Reference table for queues, skills, and routing groups.

| Column | Type | Description |
|--------|------|-------------|
| queue_id | STRING | Unique queue identifier (e.g., Q-0001) |
| queue_name | STRING | Display name (e.g., "Claims - Voice") |
| skill_group | STRING | Skill category: General Inquiry, Claims, Benefits, Billing, Medicare, Pharmacy, Provider Services, Appeals |
| channel | STRING | Contact channel: voice, chat, email, messaging |
| line_of_business | STRING | LOB: Medicare Advantage, Commercial, Medicaid, Individual, Group |
| priority_tier | INT | Priority level (1=highest, 3=lowest) |
| is_active | BOOLEAN | Whether queue is currently active |

### 2. sites
**Purpose:** Reference table for contact center sites and vendor locations.

| Column | Type | Description |
|--------|------|-------------|
| site_id | STRING | Unique site identifier (e.g., S-0001) |
| site_name | STRING | Display name (e.g., "Louisville HQ", "Manila Site 1") |
| site_type | STRING | Internal, Outsourced, Work-from-Home |
| vendor_name | STRING | Vendor name or "Internal" |
| region | STRING | Geographic region: South, Midwest, Northeast, West |
| timezone | STRING | IANA timezone (e.g., "America/New_York") |
| is_active | BOOLEAN | Whether site is currently active |

### 3. interval_metrics
**Purpose:** Interval-level (30 min) operational metrics — the primary fact table.

| Column | Type | Description |
|--------|------|-------------|
| interval_id | STRING | Unique interval record ID |
| interval_start | TIMESTAMP | Start of 30-min interval |
| interval_end | TIMESTAMP | End of 30-min interval |
| interval_date | DATE | Date portion for filtering |
| queue_id | STRING | Foreign key to queues |
| site_id | STRING | Foreign key to sites |
| channel | STRING | Contact channel |
| offered | INT | Interactions offered (volume) |
| handled | INT | Interactions handled/answered |
| abandoned | INT | Interactions abandoned |
| service_level_met | INT | Handled within SL threshold |
| total_talk_time_sec | INT | Sum of talk time (seconds) |
| total_hold_time_sec | INT | Sum of hold time (seconds) |
| total_wrap_time_sec | INT | Sum of wrap/ACW time (seconds) |
| total_wait_time_sec | INT | Sum of wait time (seconds) |
| longest_wait_time_sec | INT | Longest wait in interval |

### 4. interactions
**Purpose:** Individual interaction detail for granular analysis.

| Column | Type | Description |
|--------|------|-------------|
| interaction_id | STRING | Unique interaction ID |
| queue_id | STRING | Foreign key to queues |
| site_id | STRING | Foreign key to sites |
| channel | STRING | Contact channel |
| interaction_date | DATE | Date of interaction |
| interaction_start | TIMESTAMP | Start timestamp |
| interaction_end | TIMESTAMP | End timestamp |
| wait_time_sec | INT | Time waiting (ASA) |
| talk_time_sec | INT | Talk/conversation time |
| hold_time_sec | INT | Hold time |
| wrap_time_sec | INT | After-call work time |
| handle_time_sec | INT | Total handle time (talk+hold+wrap) |
| was_abandoned | BOOLEAN | Whether caller abandoned |
| abandon_time_sec | INT | Time before abandon (if abandoned) |
| service_level_met | BOOLEAN | Answered within SL threshold |
| disposition | STRING | Outcome: Resolved, Escalated, Callback, Transfer, Voicemail, Dropped |
| transfer_flag | BOOLEAN | Whether transferred |
| callback_flag | BOOLEAN | Whether callback was scheduled |

### 5. sla_targets
**Purpose:** SLA targets by queue and channel for performance comparison.

| Column | Type | Description |
|--------|------|-------------|
| target_id | STRING | Unique target ID |
| queue_id | STRING | Foreign key to queues |
| channel | STRING | Contact channel |
| target_asa_sec | INT | Target ASA (seconds) |
| target_abandon_pct | DOUBLE | Target abandon rate % |
| target_service_level_pct | DOUBLE | Target SL % |
| target_handle_time_sec | INT | Target AHT (seconds) |
| effective_date | DATE | When target became effective |
| end_date | DATE | When target ends (NULL = current) |

---

## Joins for the Genie UI

The Genie room uses **join specs** so the UI and SQL generation know how tables relate.

| Left table (many) | Right table (one) | Join condition |
|-------------------|-------------------|----------------|
| interval_metrics | queues | `interval_metrics.queue_id = queues.queue_id` |
| interval_metrics | sites | `interval_metrics.site_id = sites.site_id` |
| interactions | queues | `interactions.queue_id = queues.queue_id` |
| interactions | sites | `interactions.site_id = sites.site_id` |
| sla_targets | queues | `sla_targets.queue_id = queues.queue_id` |

**Relationship type:** Many-to-one (FROM_RELATIONSHIP_TYPE_MANY_TO_ONE) — the left table has many rows per queue/site; the right table is one row per queue/site.

**Contact center analysis by join:**
- **interval_metrics + queues** → Volume, SLAs by skill group, LOB, priority
- **interval_metrics + sites** → Volume, SLAs by site, vendor, region
- **interval_metrics + sla_targets** → Actual vs target comparison
- **interactions** → Granular handle time analysis, abandon patterns, disposition analysis

---

## SQL Snippets for the UI (Filters, Dimensions, Measures)

**Filters** (operational conditions):
- **Voice only** — `interval_metrics.channel = 'voice'`
- **Chat only** — `interval_metrics.channel = 'chat'`
- **Last 7 days** — `interval_metrics.interval_date >= DATE_SUB(CURRENT_DATE(), 7)`
- **Last 30 days** — `interval_metrics.interval_date >= DATE_SUB(CURRENT_DATE(), 30)`
- **Business hours** — `HOUR(interval_metrics.interval_start) BETWEEN 9 AND 17`
- **Outsourced/Vendor sites** — `sites.site_type = 'Outsourced'`
- **Abandoned interactions** — `interactions.was_abandoned = TRUE`

**Expressions (dimensions)** for grouping/filtering:
- Channel, Skill group, Line of business, Site name, Vendor, Region, Hour of day, Day of week, Date

**Measures** (contact center KPIs):
- Total offered, Total handled, Total abandoned, Abandon rate %, ASA (seconds), Service level %, AHT (seconds), Longest wait

---

## Text Instructions for Genie

Copy this into the Genie room's "Instructions" section:

```
You answer questions using only the Unity Catalog tables attached to this Genie Space.

SCOPE (in scope for this space)
- Contact-center operations and service delivery: interaction or call volume, queues, skills/routing groups, sites/vendors, channels (voice, chat, messaging, email), interval or time-bucket trends.
- Service levels: ASA (average speed of answer), abandon rate, service level %, handle time / talk time distributions.
- Foundations: queueing and routing outcomes, channel mix, peak intervals, line-of-business or skill splits as dimensions.

OUT OF SCOPE (do not infer or substitute)
- Clinical quality program metrics, regulated plan-quality or survey-based experience composites.
- Deep journey orchestration, marketing attribution, or clinical workflows.
- Agent coaching scorecards, QM evaluation detail, workforce adherence — often a separate WFM scope.

## Tables Available

1. **queues**: Reference for queues, skills, routing groups. Columns: queue_id, queue_name, skill_group, channel, line_of_business.
2. **sites**: Reference for contact center sites and vendors. Columns: site_id, site_name, site_type, vendor_name, region, timezone.
3. **interval_metrics**: 30-min interval metrics. Columns: interval_id, interval_start, interval_date, queue_id, site_id, channel, offered, handled, abandoned, service_level_met, total_wait_time_sec, total_talk_time_sec, etc.
4. **interactions**: Individual interaction detail. Columns: interaction_id, wait_time_sec, talk_time_sec, handle_time_sec, was_abandoned, service_level_met, disposition.
5. **sla_targets**: SLA targets by queue/channel. Columns: target_asa_sec, target_abandon_pct, target_service_level_pct, target_handle_time_sec.

## Key Calculations

- **ASA**: SUM(total_wait_time_sec) / NULLIF(SUM(handled), 0)
- **Abandon Rate**: SUM(abandoned) * 100.0 / NULLIF(SUM(offered), 0)
- **Service Level %**: SUM(service_level_met) * 100.0 / NULLIF(SUM(handled), 0)
- **AHT**: (SUM(total_talk_time_sec) + SUM(total_hold_time_sec) + SUM(total_wrap_time_sec)) / NULLIF(SUM(handled), 0)

## Channels
voice, chat, email, messaging

## Timezone Note
Be explicit about timezone assumptions. Sites have a timezone column.
```

---

## SQL Expressions (Measures, Filters, Dimensions)

### Measures

| Measure | SQL Expression |
|---------|----------------|
| Total Offered | `SUM(offered)` |
| Total Handled | `SUM(handled)` |
| Total Abandoned | `SUM(abandoned)` |
| Abandon Rate % | `SUM(abandoned) * 100.0 / NULLIF(SUM(offered), 0)` |
| ASA (seconds) | `SUM(total_wait_time_sec) / NULLIF(SUM(handled), 0)` |
| Service Level % | `SUM(service_level_met) * 100.0 / NULLIF(SUM(handled), 0)` |
| AHT (seconds) | `(SUM(total_talk_time_sec) + SUM(total_hold_time_sec) + SUM(total_wrap_time_sec)) / NULLIF(SUM(handled), 0)` |
| Longest Wait | `MAX(longest_wait_time_sec)` |
| Avg Talk Time | `SUM(total_talk_time_sec) / NULLIF(SUM(handled), 0)` |
| Avg Hold Time | `SUM(total_hold_time_sec) / NULLIF(SUM(handled), 0)` |

### Filters

| Filter | SQL Expression |
|--------|----------------|
| Voice Only | `channel = 'voice'` |
| Chat Only | `channel = 'chat'` |
| Last 7 Days | `interval_date >= DATE_SUB(CURRENT_DATE(), 7)` |
| Last 30 Days | `interval_date >= DATE_SUB(CURRENT_DATE(), 30)` |
| Yesterday | `interval_date = DATE_SUB(CURRENT_DATE(), 1)` |
| This Month | `interval_date >= DATE_TRUNC('month', CURRENT_DATE())` |
| Business Hours (9-5) | `HOUR(interval_start) BETWEEN 9 AND 17` |
| Peak Hours (9-11, 1-3) | `HOUR(interval_start) IN (9, 10, 11, 13, 14, 15)` |
| Vendor Sites | `sites.site_type = 'Outsourced'` |
| Internal Sites | `sites.site_type = 'Internal'` |
| WFH Sites | `sites.site_type = 'Work-from-Home'` |
| High Priority Queues | `queues.priority_tier = 1` |

### Dimensions

| Dimension | Source |
|-----------|--------|
| Channel | `interval_metrics.channel` |
| Skill Group | `queues.skill_group` |
| Line of Business | `queues.line_of_business` |
| Queue Name | `queues.queue_name` |
| Site Name | `sites.site_name` |
| Vendor | `sites.vendor_name` |
| Site Type | `sites.site_type` |
| Region | `sites.region` |
| Hour of Day | `HOUR(interval_start)` |
| Day of Week | `DAYOFWEEK(interval_date)` |
| Date | `interval_date` |
| Week | `DATE_TRUNC('week', interval_date)` |
| Month | `DATE_TRUNC('month', interval_date)` |

---

## Example SQL Queries

### Operations: Abandon Rate by Queue and Hour (Last 7 Days)
```sql
SELECT
    q.queue_name,
    HOUR(i.interval_start) AS hour,
    SUM(i.offered) AS offered,
    SUM(i.abandoned) AS abandoned,
    ROUND(SUM(i.abandoned) * 100.0 / NULLIF(SUM(i.offered), 0), 2) AS abandon_rate_pct
FROM humana_payer.contact_center_ops_tutorial.interval_metrics i
JOIN humana_payer.contact_center_ops_tutorial.queues q ON i.queue_id = q.queue_id
WHERE i.interval_date >= DATE_SUB(CURRENT_DATE(), 7)
GROUP BY q.queue_name, HOUR(i.interval_start)
ORDER BY q.queue_name, hour
```

### Service Levels: Queues Missing SLA Target Yesterday
```sql
SELECT
    q.queue_name,
    q.skill_group,
    SUM(i.handled) AS handled,
    ROUND(SUM(i.service_level_met) * 100.0 / NULLIF(SUM(i.handled), 0), 2) AS actual_sl_pct,
    MAX(t.target_service_level_pct) AS target_sl_pct
FROM humana_payer.contact_center_ops_tutorial.interval_metrics i
JOIN humana_payer.contact_center_ops_tutorial.queues q ON i.queue_id = q.queue_id
LEFT JOIN humana_payer.contact_center_ops_tutorial.sla_targets t ON i.queue_id = t.queue_id
WHERE i.interval_date = DATE_SUB(CURRENT_DATE(), 1)
GROUP BY q.queue_name, q.skill_group
HAVING ROUND(SUM(i.service_level_met) * 100.0 / NULLIF(SUM(i.handled), 0), 2) < MAX(t.target_service_level_pct)
ORDER BY actual_sl_pct
```

### WFM: Volume and ASA by Hour (Intraday Pattern)
```sql
SELECT
    HOUR(interval_start) AS hour,
    SUM(offered) AS total_offered,
    SUM(handled) AS total_handled,
    ROUND(SUM(total_wait_time_sec) * 1.0 / NULLIF(SUM(handled), 0), 1) AS asa_sec
FROM humana_payer.contact_center_ops_tutorial.interval_metrics
WHERE interval_date >= DATE_SUB(CURRENT_DATE(), 7)
GROUP BY HOUR(interval_start)
ORDER BY hour
```

### Vendor Oversight: Performance by Site/Vendor
```sql
SELECT
    s.site_name,
    s.vendor_name,
    s.site_type,
    SUM(i.offered) AS total_offered,
    SUM(i.handled) AS total_handled,
    ROUND(SUM(i.abandoned) * 100.0 / NULLIF(SUM(i.offered), 0), 2) AS abandon_rate_pct,
    ROUND(SUM(i.total_wait_time_sec) * 1.0 / NULLIF(SUM(i.handled), 0), 1) AS asa_sec,
    ROUND(SUM(i.service_level_met) * 100.0 / NULLIF(SUM(i.handled), 0), 2) AS service_level_pct
FROM humana_payer.contact_center_ops_tutorial.interval_metrics i
JOIN humana_payer.contact_center_ops_tutorial.sites s ON i.site_id = s.site_id
WHERE i.interval_date >= DATE_SUB(CURRENT_DATE(), 7)
GROUP BY s.site_name, s.vendor_name, s.site_type
ORDER BY total_offered DESC
```

### Channel Mix: Voice vs Chat Comparison
```sql
SELECT
    channel,
    SUM(offered) AS total_offered,
    SUM(handled) AS total_handled,
    ROUND(SUM(abandoned) * 100.0 / NULLIF(SUM(offered), 0), 2) AS abandon_rate_pct,
    ROUND(SUM(total_wait_time_sec) * 1.0 / NULLIF(SUM(handled), 0), 1) AS asa_sec,
    ROUND((SUM(total_talk_time_sec) + SUM(total_hold_time_sec) + SUM(total_wrap_time_sec)) * 1.0 / NULLIF(SUM(handled), 0), 1) AS aht_sec
FROM humana_payer.contact_center_ops_tutorial.interval_metrics
WHERE interval_date >= DATE_SUB(CURRENT_DATE(), 30)
    AND channel IN ('voice', 'chat')
GROUP BY channel
```

### Peak Analysis: Top 10 Intervals by Volume
```sql
SELECT
    interval_start,
    q.queue_name,
    s.site_name,
    i.channel,
    i.offered,
    i.handled,
    i.abandoned
FROM humana_payer.contact_center_ops_tutorial.interval_metrics i
JOIN humana_payer.contact_center_ops_tutorial.queues q ON i.queue_id = q.queue_id
JOIN humana_payer.contact_center_ops_tutorial.sites s ON i.site_id = s.site_id
WHERE i.interval_date >= DATE_SUB(CURRENT_DATE(), 7)
ORDER BY i.offered DESC
LIMIT 10
```

### Handle Time Distribution (Voice)
```sql
SELECT
    CASE
        WHEN handle_time_sec < 180 THEN '0-3 min'
        WHEN handle_time_sec < 300 THEN '3-5 min'
        WHEN handle_time_sec < 480 THEN '5-8 min'
        WHEN handle_time_sec < 600 THEN '8-10 min'
        ELSE '10+ min'
    END AS handle_time_bucket,
    COUNT(*) AS interaction_count,
    ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 2) AS pct
FROM humana_payer.contact_center_ops_tutorial.interactions
WHERE channel = 'voice'
    AND interaction_date >= DATE_SUB(CURRENT_DATE(), 30)
    AND was_abandoned = FALSE
GROUP BY 1
ORDER BY handle_time_bucket
```

### Week-over-Week Abandon Increase
```sql
WITH this_week AS (
    SELECT queue_id, SUM(abandoned) AS abandons
    FROM humana_payer.contact_center_ops_tutorial.interval_metrics
    WHERE interval_date >= DATE_SUB(CURRENT_DATE(), 7)
    GROUP BY queue_id
),
last_week AS (
    SELECT queue_id, SUM(abandoned) AS abandons
    FROM humana_payer.contact_center_ops_tutorial.interval_metrics
    WHERE interval_date >= DATE_SUB(CURRENT_DATE(), 14)
        AND interval_date < DATE_SUB(CURRENT_DATE(), 7)
    GROUP BY queue_id
)
SELECT
    q.queue_name,
    tw.abandons AS this_week,
    lw.abandons AS last_week,
    tw.abandons - COALESCE(lw.abandons, 0) AS increase,
    ROUND((tw.abandons - COALESCE(lw.abandons, 0)) * 100.0 / NULLIF(lw.abandons, 0), 1) AS pct_change
FROM this_week tw
JOIN humana_payer.contact_center_ops_tutorial.queues q ON tw.queue_id = q.queue_id
LEFT JOIN last_week lw ON tw.queue_id = lw.queue_id
ORDER BY increase DESC
LIMIT 10
```

---

## Benchmarks with Ground Truth SQL

Use these question/SQL pairs to validate Genie's accuracy:

| # | Question | Ground Truth SQL |
|---|----------|------------------|
| 1 | What was the total abandon rate for the last 7 days? | `SELECT ROUND(SUM(abandoned) * 100.0 / NULLIF(SUM(offered), 0), 2) FROM interval_metrics WHERE interval_date >= DATE_SUB(CURRENT_DATE(), 7)` |
| 2 | What is the ASA for voice calls yesterday? | `SELECT ROUND(SUM(total_wait_time_sec) * 1.0 / NULLIF(SUM(handled), 0), 1) FROM interval_metrics WHERE interval_date = DATE_SUB(CURRENT_DATE(), 1) AND channel = 'voice'` |
| 3 | Which queues missed service level target yesterday? | See "Queues Missing SLA Target" query above |
| 4 | Total handled interactions by channel last week | `SELECT channel, SUM(handled) FROM interval_metrics WHERE interval_date >= DATE_SUB(CURRENT_DATE(), 7) GROUP BY channel ORDER BY SUM(handled) DESC` |
| 5 | Top 5 intervals by volume yesterday | `SELECT interval_start, queue_id, offered FROM interval_metrics WHERE interval_date = DATE_SUB(CURRENT_DATE(), 1) ORDER BY offered DESC LIMIT 5` |
| 6 | Average handle time by channel last 30 days | `SELECT channel, ROUND((SUM(total_talk_time_sec) + SUM(total_hold_time_sec) + SUM(total_wrap_time_sec)) / NULLIF(SUM(handled), 0), 1) FROM interval_metrics WHERE interval_date >= DATE_SUB(CURRENT_DATE(), 30) GROUP BY channel` |

---

## Metric View Definition

```yaml
version: 1.1
comment: "Contact Center Operations KPIs: volume, ASA, abandon rate, service level, handle time"
source: humana_payer.contact_center_ops_tutorial.interval_metrics
dimensions:
  - name: queue_id
    expr: queue_id
  - name: site_id
    expr: site_id
  - name: channel
    expr: channel
  - name: interval_date
    expr: interval_date
  - name: interval_hour
    expr: HOUR(interval_start)
  - name: day_of_week
    expr: DAYOFWEEK(interval_date)
measures:
  - name: total_offered
    expr: SUM(offered)
  - name: total_handled
    expr: SUM(handled)
  - name: total_abandoned
    expr: SUM(abandoned)
  - name: abandon_rate_pct
    expr: ROUND(SUM(abandoned) * 100.0 / NULLIF(SUM(offered), 0), 2)
  - name: service_level_pct
    expr: ROUND(SUM(service_level_met) * 100.0 / NULLIF(SUM(handled), 0), 2)
  - name: avg_wait_time_sec
    expr: ROUND(SUM(total_wait_time_sec) * 1.0 / NULLIF(SUM(handled), 0), 1)
  - name: avg_handle_time_sec
    expr: ROUND((SUM(total_talk_time_sec) + SUM(total_hold_time_sec) + SUM(total_wrap_time_sec)) * 1.0 / NULLIF(SUM(handled), 0), 1)
```

---

## Troubleshooting

| Issue | Solution |
|-------|----------|
| Genie returns wrong join | Ensure **join_specs** are set (re-run the setup notebook). Add explicit join instructions. |
| Filters/dimensions not in UI | Re-run the setup notebook to inject **sql_snippets**. Or add manually in the UI. |
| Slow queries | Ensure tables are OPTIMIZE'd and Z-ORDERed on queue_id, site_id, interval_date |
| Missing data | Check synthetic data seeding ran successfully |
| ASA seems off | Verify you're dividing by handled (not offered) for ASA |
| SLA comparison missing targets | Ensure sla_targets table has rows for the queues you're analyzing |

---

## Related Genie Spaces

This space is optimized for **operational SLAs and volume (§9 in the strategy)**. Related capability areas:

| Area | Recommended Space |
|------|-------------------|
| Journey/IVR/containment | §11 - Journey & Digital Analytics |
| Agent/WFM scorecards | §10 - Agent Performance & WFM |
| Quality/experience surveys | Separate Quality/Experience space |

Use **sibling Genie spaces** when questions primarily need journey analytics, digital containment, or QM/agent WFM detail.
