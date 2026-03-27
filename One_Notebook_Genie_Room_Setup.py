# Databricks notebook source
# MAGIC %md
# MAGIC # Contact Center Operations & SLAs - Genie Room Setup
# MAGIC
# MAGIC **Creates the Contact Center Operations Genie room:** schema, 5 tables, synthetic data, metric view, and Genie space.
# MAGIC
# MAGIC This room enables operations, WFM, capacity planning, and vendor oversight to explore contact center metrics using natural language:
# MAGIC - Operations: Queue volume, interval trends, peak analysis
# MAGIC - WFM: Staffing efficiency, forecast vs actual
# MAGIC - Service Levels: ASA, abandon rate, service level %, handle time
# MAGIC - Capacity Planning: Channel mix, site/vendor performance
# MAGIC - Vendor Oversight: Vendor SLA compliance, comparative analysis
# MAGIC
# MAGIC **Catalog:** Uses existing `humana_payer` (never creates a catalog)
# MAGIC **Schema:** Created if not exists

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Configuration (edit these and run)

# COMMAND ----------

# ----- Edit these to match your workspace -----
# Catalog: already exists; use humana_payer or your own
CATALOG = "humana_payer"
# Schema: created if not exists
SCHEMA = "contact_center_ops_tutorial"
WAREHOUSE_ID = "your-warehouse-id"  # SQL Warehouse ID from Databricks
GENIE_DISPLAY_NAME = "Contact Center - Operations & Service Levels"
GENIE_DESCRIPTION = "Natural-language analytics for contact-center operations: queues, routing/skills, channels, interval-level volume, ASA, abandon, service level, and handle-time patterns"

# Optional: seed row counts
NUM_INTERVALS = 50000  # ~30 min intervals over several months
NUM_INTERACTIONS = 100000
NUM_QUEUE_ASSIGNMENTS = 80000
NUM_SLA_TARGETS = 50

# COMMAND ----------

# Derived table names (do not edit)
BASE = f"{CATALOG}.{SCHEMA}"
INTERVAL_METRICS_TABLE = f"{BASE}.interval_metrics"
INTERACTIONS_TABLE = f"{BASE}.interactions"
QUEUES_TABLE = f"{BASE}.queues"
SITES_TABLE = f"{BASE}.sites"
SLA_TARGETS_TABLE = f"{BASE}.sla_targets"
CONFIG_TABLE = f"{BASE}.config_genie"
MV_CONTACT_CENTER_OPS = f"{BASE}.mv_contact_center_ops"

print(f"Catalog: {CATALOG}, Schema: {SCHEMA}")
print(f"Warehouse: {WAREHOUSE_ID}")
print(f"Genie: {GENIE_DISPLAY_NAME}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Use catalog; create schema if not exists

# COMMAND ----------

spark.sql(f"USE CATALOG {CATALOG}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
spark.sql(f"USE SCHEMA {SCHEMA}")
print(f"Using {CATALOG}.{SCHEMA} (schema created or reused)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Create tables (5 for Contact Center Ops + config_genie)

# COMMAND ----------

# Table 1: queues - Reference table for queue/skill groups
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {QUEUES_TABLE} (
  queue_id STRING NOT NULL,
  queue_name STRING,
  skill_group STRING,
  channel STRING,
  line_of_business STRING,
  priority_tier INT,
  is_active BOOLEAN,
  CONSTRAINT queues_pk PRIMARY KEY(queue_id)
) USING DELTA
COMMENT 'Reference table for queues, skills, and routing groups'
""")
print(f"Table {QUEUES_TABLE} OK")

# COMMAND ----------

# Table 2: sites - Reference table for sites/vendors
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {SITES_TABLE} (
  site_id STRING NOT NULL,
  site_name STRING,
  site_type STRING,
  vendor_name STRING,
  region STRING,
  timezone STRING,
  is_active BOOLEAN,
  CONSTRAINT sites_pk PRIMARY KEY(site_id)
) USING DELTA
COMMENT 'Reference table for contact center sites and vendor locations'
""")
print(f"Table {SITES_TABLE} OK")

# COMMAND ----------

# Table 3: interval_metrics - Fact table with 30-min interval aggregates
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {INTERVAL_METRICS_TABLE} (
  interval_id STRING NOT NULL,
  interval_start TIMESTAMP,
  interval_end TIMESTAMP,
  interval_date DATE,
  queue_id STRING,
  site_id STRING,
  channel STRING,
  offered INT,
  handled INT,
  abandoned INT,
  service_level_met INT,
  total_talk_time_sec INT,
  total_hold_time_sec INT,
  total_wrap_time_sec INT,
  total_wait_time_sec INT,
  longest_wait_time_sec INT,
  CONSTRAINT interval_metrics_pk PRIMARY KEY(interval_id)
) USING DELTA
COMMENT 'Interval-level (30 min) operational metrics by queue, site, and channel'
""")
print(f"Table {INTERVAL_METRICS_TABLE} OK")

# COMMAND ----------

# Table 4: interactions - Individual interaction/call detail
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {INTERACTIONS_TABLE} (
  interaction_id STRING NOT NULL,
  queue_id STRING,
  site_id STRING,
  channel STRING,
  interaction_date DATE,
  interaction_start TIMESTAMP,
  interaction_end TIMESTAMP,
  wait_time_sec INT,
  talk_time_sec INT,
  hold_time_sec INT,
  wrap_time_sec INT,
  handle_time_sec INT,
  was_abandoned BOOLEAN,
  abandon_time_sec INT,
  service_level_met BOOLEAN,
  disposition STRING,
  transfer_flag BOOLEAN,
  callback_flag BOOLEAN,
  CONSTRAINT interactions_pk PRIMARY KEY(interaction_id)
) USING DELTA
COMMENT 'Individual interaction detail for granular analysis (voice, chat, email, etc.)'
""")
print(f"Table {INTERACTIONS_TABLE} OK")

# COMMAND ----------

# Table 5: sla_targets - Reference table for SLA thresholds by queue/channel
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {SLA_TARGETS_TABLE} (
  target_id STRING NOT NULL,
  queue_id STRING,
  channel STRING,
  target_asa_sec INT,
  target_abandon_pct DOUBLE,
  target_service_level_pct DOUBLE,
  target_handle_time_sec INT,
  effective_date DATE,
  end_date DATE,
  CONSTRAINT sla_targets_pk PRIMARY KEY(target_id)
) USING DELTA
COMMENT 'SLA targets by queue and channel for performance comparison'
""")
print(f"Table {SLA_TARGETS_TABLE} OK")

# COMMAND ----------

# Config table for Genie space ID
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CONFIG_TABLE} (
  config_key STRING NOT NULL,
  config_value STRING NOT NULL,
  created_at TIMESTAMP NOT NULL,
  CONSTRAINT config_genie_pk PRIMARY KEY(config_key)
) USING DELTA
COMMENT 'Configuration for Genie room (e.g. genie_space_id)'
""")
print(f"Table {CONFIG_TABLE} OK")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3b. Create metric view (mv_contact_center_ops)

# COMMAND ----------

yaml_spec = f"""
version: 1.1
comment: "Contact Center Operations KPIs: volume, ASA, abandon rate, service level, handle time"
source: {INTERVAL_METRICS_TABLE}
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
"""

spark.sql(f"""
CREATE OR REPLACE VIEW {MV_CONTACT_CENTER_OPS}
WITH METRICS
LANGUAGE YAML
AS $$
{yaml_spec}
$$
""")
print(f"Metric view {MV_CONTACT_CENTER_OPS} OK")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Seed synthetic data

# COMMAND ----------

import random
from datetime import date, datetime, timedelta
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType, BooleanType, DateType, TimestampType

random.seed(42)

# Reference data
channels = ["voice", "chat", "email", "messaging"]
skill_groups = ["General Inquiry", "Claims", "Benefits", "Billing", "Medicare", "Pharmacy", "Provider Services", "Appeals"]
lines_of_business = ["Medicare Advantage", "Commercial", "Medicaid", "Individual", "Group"]
regions = ["South", "Midwest", "Northeast", "West"]
vendor_names = ["Internal", "Vendor A - Teleperformance", "Vendor B - Concentrix", "Vendor C - TTEC"]
site_types = ["Internal", "Outsourced", "Work-from-Home"]
dispositions = ["Resolved", "Escalated", "Callback Scheduled", "Transfer", "Voicemail", "Dropped"]

# COMMAND ----------

# Generate queues reference data
queue_rows = []
queue_id = 0
for skill in skill_groups:
    for channel in channels:
        queue_rows.append((
            f"Q-{queue_id:04d}",
            f"{skill} - {channel.title()}",
            skill,
            channel,
            random.choice(lines_of_business),
            random.randint(1, 3),
            True
        ))
        queue_id += 1

queue_schema = StructType([
    StructField("queue_id", StringType()),
    StructField("queue_name", StringType()),
    StructField("skill_group", StringType()),
    StructField("channel", StringType()),
    StructField("line_of_business", StringType()),
    StructField("priority_tier", IntegerType()),
    StructField("is_active", BooleanType()),
])

spark.createDataFrame(queue_rows, queue_schema).write.mode("overwrite").saveAsTable(QUEUES_TABLE)
print(f"Wrote {len(queue_rows)} rows to {QUEUES_TABLE}")

# COMMAND ----------

# Generate sites reference data
site_rows = []
site_names = [
    ("Louisville HQ", "Internal", "Internal", "South", "America/New_York"),
    ("Phoenix Center", "Internal", "Internal", "West", "America/Phoenix"),
    ("Tampa Office", "Internal", "Internal", "South", "America/New_York"),
    ("Chicago Hub", "Internal", "Internal", "Midwest", "America/Chicago"),
    ("Manila Site 1", "Outsourced", "Vendor A - Teleperformance", "West", "Asia/Manila"),
    ("Manila Site 2", "Outsourced", "Vendor A - Teleperformance", "West", "Asia/Manila"),
    ("Bangalore Center", "Outsourced", "Vendor B - Concentrix", "West", "Asia/Kolkata"),
    ("Costa Rica", "Outsourced", "Vendor C - TTEC", "South", "America/Costa_Rica"),
    ("WFH - East", "Work-from-Home", "Internal", "Northeast", "America/New_York"),
    ("WFH - Central", "Work-from-Home", "Internal", "Midwest", "America/Chicago"),
    ("WFH - West", "Work-from-Home", "Internal", "West", "America/Los_Angeles"),
]

for i, (name, stype, vendor, region, tz) in enumerate(site_names):
    site_rows.append((
        f"S-{i:04d}",
        name,
        stype,
        vendor,
        region,
        tz,
        True
    ))

site_schema = StructType([
    StructField("site_id", StringType()),
    StructField("site_name", StringType()),
    StructField("site_type", StringType()),
    StructField("vendor_name", StringType()),
    StructField("region", StringType()),
    StructField("timezone", StringType()),
    StructField("is_active", BooleanType()),
])

spark.createDataFrame(site_rows, site_schema).write.mode("overwrite").saveAsTable(SITES_TABLE)
print(f"Wrote {len(site_rows)} rows to {SITES_TABLE}")

# COMMAND ----------

# Generate SLA targets
sla_rows = []
target_id = 0
for queue in queue_rows[:NUM_SLA_TARGETS]:
    queue_id = queue[0]
    channel = queue[3]

    # Different targets by channel
    if channel == "voice":
        target_asa = random.choice([20, 30, 45])
        target_abandon = random.choice([3.0, 5.0, 7.0])
        target_sl = random.choice([80.0, 85.0, 90.0])
        target_aht = random.randint(300, 480)
    elif channel == "chat":
        target_asa = random.choice([30, 45, 60])
        target_abandon = random.choice([5.0, 8.0, 10.0])
        target_sl = random.choice([75.0, 80.0, 85.0])
        target_aht = random.randint(360, 600)
    elif channel == "email":
        target_asa = random.choice([3600, 7200, 14400])  # 1hr, 2hr, 4hr
        target_abandon = 0.0  # N/A for email
        target_sl = random.choice([90.0, 95.0])
        target_aht = random.randint(300, 600)
    else:  # messaging
        target_asa = random.choice([60, 120, 180])
        target_abandon = random.choice([8.0, 10.0, 12.0])
        target_sl = random.choice([70.0, 75.0, 80.0])
        target_aht = random.randint(420, 720)

    sla_rows.append((
        f"SLA-{target_id:04d}",
        queue_id,
        channel,
        target_asa,
        target_abandon,
        target_sl,
        target_aht,
        date(2024, 1, 1),
        None
    ))
    target_id += 1

sla_schema = StructType([
    StructField("target_id", StringType()),
    StructField("queue_id", StringType()),
    StructField("channel", StringType()),
    StructField("target_asa_sec", IntegerType()),
    StructField("target_abandon_pct", DoubleType()),
    StructField("target_service_level_pct", DoubleType()),
    StructField("target_handle_time_sec", IntegerType()),
    StructField("effective_date", DateType()),
    StructField("end_date", DateType()),
])

spark.createDataFrame(sla_rows, sla_schema).write.mode("overwrite").saveAsTable(SLA_TARGETS_TABLE)
print(f"Wrote {len(sla_rows)} rows to {SLA_TARGETS_TABLE}")

# COMMAND ----------

# Generate interval_metrics - 30-min intervals
interval_rows = []
start_date = date.today() - timedelta(days=90)

# Peak hours and volume patterns
def get_volume_multiplier(hour, day_of_week):
    """Simulate realistic call volume patterns"""
    # Weekend = lower volume
    if day_of_week in [0, 6]:  # Sunday=0, Saturday=6
        base = 0.4
    else:
        base = 1.0

    # Peak hours 9-11 AM and 1-3 PM
    if 9 <= hour <= 11:
        return base * 1.5
    elif 13 <= hour <= 15:
        return base * 1.3
    elif 6 <= hour <= 8:
        return base * 0.7
    elif 18 <= hour <= 21:
        return base * 0.5
    elif hour < 6 or hour > 21:
        return base * 0.2
    else:
        return base

interval_id = 0
for day_offset in range(90):
    current_date = start_date + timedelta(days=day_offset)
    day_of_week = current_date.weekday()

    for hour in range(24):
        for half in [0, 30]:  # 30-min intervals
            interval_start = datetime.combine(current_date, datetime.min.time().replace(hour=hour, minute=half))
            interval_end = interval_start + timedelta(minutes=30)

            # Sample queues and sites for this interval
            for _ in range(random.randint(3, 8)):  # Multiple queue/site combos per interval
                queue = random.choice(queue_rows)
                site = random.choice(site_rows)
                channel = queue[3]

                volume_mult = get_volume_multiplier(hour, day_of_week)

                # Base volume varies by channel
                if channel == "voice":
                    base_offered = int(random.uniform(20, 80) * volume_mult)
                elif channel == "chat":
                    base_offered = int(random.uniform(15, 50) * volume_mult)
                elif channel == "email":
                    base_offered = int(random.uniform(10, 40) * volume_mult)
                else:
                    base_offered = int(random.uniform(5, 25) * volume_mult)

                if base_offered < 1:
                    continue

                # Abandonment rate 3-12% typically
                abandon_rate = random.uniform(0.03, 0.12)
                abandoned = int(base_offered * abandon_rate)
                handled = base_offered - abandoned

                # Service level: 75-95% of handled within threshold
                sl_rate = random.uniform(0.75, 0.95)
                service_level_met = int(handled * sl_rate)

                # Time metrics (in seconds)
                avg_talk = random.randint(180, 420)
                avg_hold = random.randint(10, 60)
                avg_wrap = random.randint(30, 90)
                avg_wait = random.randint(15, 120)

                interval_rows.append((
                    f"INT-{interval_id:08d}",
                    interval_start,
                    interval_end,
                    current_date,
                    queue[0],
                    site[0],
                    channel,
                    base_offered,
                    handled,
                    abandoned,
                    service_level_met,
                    avg_talk * handled,
                    avg_hold * handled,
                    avg_wrap * handled,
                    avg_wait * handled,
                    random.randint(avg_wait, avg_wait * 3)
                ))
                interval_id += 1

                if interval_id >= NUM_INTERVALS:
                    break
            if interval_id >= NUM_INTERVALS:
                break
        if interval_id >= NUM_INTERVALS:
            break
    if interval_id >= NUM_INTERVALS:
        break

interval_schema = StructType([
    StructField("interval_id", StringType()),
    StructField("interval_start", TimestampType()),
    StructField("interval_end", TimestampType()),
    StructField("interval_date", DateType()),
    StructField("queue_id", StringType()),
    StructField("site_id", StringType()),
    StructField("channel", StringType()),
    StructField("offered", IntegerType()),
    StructField("handled", IntegerType()),
    StructField("abandoned", IntegerType()),
    StructField("service_level_met", IntegerType()),
    StructField("total_talk_time_sec", IntegerType()),
    StructField("total_hold_time_sec", IntegerType()),
    StructField("total_wrap_time_sec", IntegerType()),
    StructField("total_wait_time_sec", IntegerType()),
    StructField("longest_wait_time_sec", IntegerType()),
])

spark.createDataFrame(interval_rows, interval_schema).write.mode("overwrite").saveAsTable(INTERVAL_METRICS_TABLE)
print(f"Wrote {len(interval_rows)} rows to {INTERVAL_METRICS_TABLE}")

# COMMAND ----------

# Generate interactions detail
interaction_rows = []

for i in range(NUM_INTERACTIONS):
    queue = random.choice(queue_rows)
    site = random.choice(site_rows)
    channel = queue[3]

    # Random date within last 90 days
    interaction_date = date.today() - timedelta(days=random.randint(0, 90))
    hour = random.choices(range(24), weights=[
        0.01, 0.01, 0.01, 0.01, 0.02, 0.03,  # 0-5 AM
        0.05, 0.08, 0.10, 0.12, 0.11, 0.10,  # 6-11 AM
        0.08, 0.09, 0.08, 0.07, 0.05, 0.04,  # 12-5 PM
        0.03, 0.02, 0.01, 0.01, 0.01, 0.01   # 6-11 PM
    ])[0]
    minute = random.randint(0, 59)
    second = random.randint(0, 59)

    interaction_start = datetime.combine(interaction_date, datetime.min.time().replace(hour=hour, minute=minute, second=second))

    # Wait time (ASA)
    if channel == "voice":
        wait_time = random.choices(
            [random.randint(5, 20), random.randint(21, 45), random.randint(46, 120), random.randint(121, 300)],
            weights=[0.4, 0.35, 0.2, 0.05]
        )[0]
    elif channel == "chat":
        wait_time = random.randint(10, 180)
    elif channel == "email":
        wait_time = random.randint(60, 14400)  # 1 min to 4 hours
    else:
        wait_time = random.randint(30, 300)

    # Abandoned?
    was_abandoned = random.random() < 0.07  # 7% abandon rate

    if was_abandoned:
        abandon_time = random.randint(10, wait_time) if wait_time > 10 else wait_time
        talk_time = 0
        hold_time = 0
        wrap_time = 0
        handle_time = 0
        service_level_met = False
        disposition = "Dropped"
        interaction_end = interaction_start + timedelta(seconds=abandon_time)
    else:
        abandon_time = None
        talk_time = random.randint(60, 600) if channel in ["voice", "chat"] else random.randint(30, 300)
        hold_time = random.randint(0, 120) if random.random() < 0.3 else 0
        wrap_time = random.randint(15, 90)
        handle_time = talk_time + hold_time + wrap_time

        # Service level based on wait time vs threshold (assume 30s for voice, 60s for others)
        threshold = 30 if channel == "voice" else 60
        service_level_met = wait_time <= threshold

        disposition = random.choice(dispositions)
        interaction_end = interaction_start + timedelta(seconds=wait_time + handle_time)

    transfer_flag = disposition == "Transfer" or random.random() < 0.08
    callback_flag = disposition == "Callback Scheduled" or random.random() < 0.05

    interaction_rows.append((
        f"IX-{i:08d}",
        queue[0],
        site[0],
        channel,
        interaction_date,
        interaction_start,
        interaction_end,
        wait_time,
        talk_time,
        hold_time,
        wrap_time,
        handle_time,
        was_abandoned,
        abandon_time,
        service_level_met,
        disposition,
        transfer_flag,
        callback_flag
    ))

interaction_schema = StructType([
    StructField("interaction_id", StringType()),
    StructField("queue_id", StringType()),
    StructField("site_id", StringType()),
    StructField("channel", StringType()),
    StructField("interaction_date", DateType()),
    StructField("interaction_start", TimestampType()),
    StructField("interaction_end", TimestampType()),
    StructField("wait_time_sec", IntegerType()),
    StructField("talk_time_sec", IntegerType()),
    StructField("hold_time_sec", IntegerType()),
    StructField("wrap_time_sec", IntegerType()),
    StructField("handle_time_sec", IntegerType()),
    StructField("was_abandoned", BooleanType()),
    StructField("abandon_time_sec", IntegerType()),
    StructField("service_level_met", BooleanType()),
    StructField("disposition", StringType()),
    StructField("transfer_flag", BooleanType()),
    StructField("callback_flag", BooleanType()),
])

spark.createDataFrame(interaction_rows, interaction_schema).write.mode("overwrite").saveAsTable(INTERACTIONS_TABLE)
print(f"Wrote {len(interaction_rows)} rows to {INTERACTIONS_TABLE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Create Genie space

# COMMAND ----------

# MAGIC %pip install databricks-sdk --quiet

# COMMAND ----------

import json
import uuid
from databricks.sdk import WorkspaceClient

w = WorkspaceClient()

# COMMAND ----------

# Drop and recreate only the Genie room created by this notebook
try:
    resp = w.api_client.do("GET", "/api/2.0/genie/spaces")
    for space in resp.get("spaces", []):
        if space.get("title") == GENIE_DISPLAY_NAME:
            old_id = space.get("space_id")
            w.api_client.do("DELETE", f"/api/2.0/genie/spaces/{old_id}")
            print(f"Deleted existing space '{GENIE_DISPLAY_NAME}' ({old_id})")
            break
except Exception as e:
    print(f"Check/delete existing: {e}")

# COMMAND ----------

# Build serialized_space (version 2: joins, sql_snippets, example_question_sqls, benchmarks for UI)
def _id():
    return uuid.uuid4().hex  # API requires lowercase 32-hex UUID without hyphens

tables_sorted = sorted(
    [
        {"identifier": INTERVAL_METRICS_TABLE},
        {"identifier": INTERACTIONS_TABLE},
        {"identifier": QUEUES_TABLE},
        {"identifier": SITES_TABLE},
        {"identifier": SLA_TARGETS_TABLE},
    ],
    key=lambda x: x["identifier"],
)
metric_views_list = [{"identifier": MV_CONTACT_CENTER_OPS}]

text_instructions = f"""You answer questions using only the Unity Catalog tables attached to this Genie Space.

SCOPE (in scope for this space)
- Contact-center operations and service delivery: interaction or call volume, queues, skills/routing groups, sites/vendors, channels (voice, chat, messaging, email), interval or time-bucket trends.
- Service levels: ASA (average speed of answer), abandon rate, service level %, handle time / talk time distributions.
- Foundations: queueing and routing outcomes, channel mix, peak intervals, line-of-business or skill splits as dimensions on the facts.

OUT OF SCOPE (do not infer or substitute)
- Clinical quality program metrics, regulated plan-quality or survey-based experience composites, risk adjustment - these belong in separate quality/experience analytics spaces.
- Deep journey orchestration, marketing attribution, or clinical workflows unless the attached tables contain those fields.
- Agent coaching scorecards, QM evaluation detail, workforce adherence - these are in separate agent/WFM or quality scopes.

## Tables Available

1. **queues**: Reference table for queues, skills, and routing groups. Columns: queue_id, queue_name, skill_group, channel, line_of_business, priority_tier.
2. **sites**: Reference table for contact center sites and vendor locations. Columns: site_id, site_name, site_type (Internal/Outsourced/WFH), vendor_name, region, timezone.
3. **interval_metrics**: Interval-level (30 min) operational metrics. Columns: interval_id, interval_start, interval_end, interval_date, queue_id, site_id, channel, offered, handled, abandoned, service_level_met, total_talk_time_sec, total_hold_time_sec, total_wrap_time_sec, total_wait_time_sec, longest_wait_time_sec.
4. **interactions**: Individual interaction detail for granular analysis. Columns: interaction_id, queue_id, site_id, channel, interaction_date, wait_time_sec, talk_time_sec, hold_time_sec, wrap_time_sec, handle_time_sec, was_abandoned, service_level_met, disposition, transfer_flag.
5. **sla_targets**: SLA targets by queue and channel for performance comparison. Columns: target_id, queue_id, channel, target_asa_sec, target_abandon_pct, target_service_level_pct, target_handle_time_sec.
6. **mv_contact_center_ops** (metric view): Dimensions queue_id, site_id, channel, interval_date, interval_hour, day_of_week; measures total_offered, total_handled, total_abandoned, abandon_rate_pct, service_level_pct, avg_wait_time_sec, avg_handle_time_sec.

## Key Calculations (Contact Center Operations)

- **ASA (Average Speed of Answer)**: AVG(wait_time_sec) for handled interactions; or SUM(total_wait_time_sec) / SUM(handled) from interval_metrics.
- **Abandon Rate**: SUM(abandoned) * 100.0 / NULLIF(SUM(offered), 0) from interval_metrics; or COUNT(was_abandoned = TRUE) * 100.0 / COUNT(*) from interactions.
- **Service Level %**: SUM(service_level_met) * 100.0 / NULLIF(SUM(handled), 0) — answered within threshold.
- **AHT (Average Handle Time)**: (SUM(total_talk_time_sec) + SUM(total_hold_time_sec) + SUM(total_wrap_time_sec)) / NULLIF(SUM(handled), 0).
- **Channel Mix**: Group by channel, calculate offered/handled distribution.

## Common Joins

- interval_metrics.queue_id = queues.queue_id
- interval_metrics.site_id = sites.site_id
- interactions.queue_id = queues.queue_id
- interactions.site_id = sites.site_id
- sla_targets.queue_id = queues.queue_id

## Channels
voice, chat, email, messaging

## Timezone Note
Be explicit about timezone assumptions for timestamps. Sites have timezone column for reference.

## Response Style
Clear tables/charts; rates as percentages; state the grain (interval × queue × channel) when summarizing."""

# Join specs for Genie UI: fact tables -> dimension tables
join_specs = [
    {"id": _id(), "left": {"identifier": INTERVAL_METRICS_TABLE, "alias": "interval_metrics"}, "right": {"identifier": QUEUES_TABLE, "alias": "queues"}, "sql": ["`interval_metrics`.`queue_id` = `queues`.`queue_id`", "--rt=FROM_RELATIONSHIP_TYPE_MANY_TO_ONE--"]},
    {"id": _id(), "left": {"identifier": INTERVAL_METRICS_TABLE, "alias": "interval_metrics"}, "right": {"identifier": SITES_TABLE, "alias": "sites"}, "sql": ["`interval_metrics`.`site_id` = `sites`.`site_id`", "--rt=FROM_RELATIONSHIP_TYPE_MANY_TO_ONE--"]},
    {"id": _id(), "left": {"identifier": INTERACTIONS_TABLE, "alias": "interactions"}, "right": {"identifier": QUEUES_TABLE, "alias": "queues"}, "sql": ["`interactions`.`queue_id` = `queues`.`queue_id`", "--rt=FROM_RELATIONSHIP_TYPE_MANY_TO_ONE--"]},
    {"id": _id(), "left": {"identifier": INTERACTIONS_TABLE, "alias": "interactions"}, "right": {"identifier": SITES_TABLE, "alias": "sites"}, "sql": ["`interactions`.`site_id` = `sites`.`site_id`", "--rt=FROM_RELATIONSHIP_TYPE_MANY_TO_ONE--"]},
    {"id": _id(), "left": {"identifier": SLA_TARGETS_TABLE, "alias": "sla_targets"}, "right": {"identifier": QUEUES_TABLE, "alias": "queues"}, "sql": ["`sla_targets`.`queue_id` = `queues`.`queue_id`", "--rt=FROM_RELATIONSHIP_TYPE_MANY_TO_ONE--"]},
]
join_specs = sorted(join_specs, key=lambda x: x["id"])

# SQL snippets: filters
sql_filters = [
    {"id": _id(), "sql": ["interval_metrics.channel = 'voice'"], "display_name": "Voice only", "instruction": ["Filter to voice/phone interactions only."], "synonyms": ["voice", "phone", "calls"]},
    {"id": _id(), "sql": ["interval_metrics.channel = 'chat'"], "display_name": "Chat only", "instruction": ["Filter to chat interactions only."], "synonyms": ["chat", "webchat", "live chat"]},
    {"id": _id(), "sql": ["interval_metrics.interval_date >= DATE_SUB(CURRENT_DATE(), 7)"], "display_name": "Last 7 days", "instruction": ["Data from the last 7 days."], "synonyms": ["last week", "past week", "7 days"]},
    {"id": _id(), "sql": ["interval_metrics.interval_date >= DATE_SUB(CURRENT_DATE(), 30)"], "display_name": "Last 30 days", "instruction": ["Data from the last 30 days."], "synonyms": ["last month", "past month", "30 days"]},
    {"id": _id(), "sql": ["HOUR(interval_metrics.interval_start) BETWEEN 9 AND 17"], "display_name": "Business hours", "instruction": ["Filter to business hours (9 AM - 5 PM)."], "synonyms": ["business hours", "working hours", "daytime"]},
    {"id": _id(), "sql": ["sites.site_type = 'Outsourced'"], "display_name": "Outsourced/Vendor sites", "instruction": ["Filter to outsourced vendor sites only."], "synonyms": ["vendor", "outsourced", "BPO", "offshore"]},
    {"id": _id(), "sql": ["interactions.was_abandoned = TRUE"], "display_name": "Abandoned interactions", "instruction": ["Filter to abandoned calls/interactions only."], "synonyms": ["abandoned", "dropped", "hang ups"]},
]

# SQL snippets: expressions (dimensions)
sql_expressions = [
    {"id": _id(), "sql": ["interval_metrics.channel"], "display_name": "Channel", "instruction": ["Group by channel: voice, chat, email, messaging."], "synonyms": ["channel", "contact type"]},
    {"id": _id(), "sql": ["queues.skill_group"], "display_name": "Skill group", "instruction": ["Group by skill group (General Inquiry, Claims, Benefits, etc.)."], "synonyms": ["skill", "skill group", "routing group"]},
    {"id": _id(), "sql": ["queues.line_of_business"], "display_name": "Line of business", "instruction": ["Group by LOB: Medicare Advantage, Commercial, Medicaid, etc."], "synonyms": ["LOB", "line of business", "product"]},
    {"id": _id(), "sql": ["sites.site_name"], "display_name": "Site name", "instruction": ["Group by contact center site."], "synonyms": ["site", "location", "center"]},
    {"id": _id(), "sql": ["sites.vendor_name"], "display_name": "Vendor", "instruction": ["Group by vendor (Internal, Vendor A, Vendor B, Vendor C)."], "synonyms": ["vendor", "outsourcer", "BPO"]},
    {"id": _id(), "sql": ["sites.region"], "display_name": "Region", "instruction": ["Group by region: South, Midwest, Northeast, West."], "synonyms": ["region", "geography"]},
    {"id": _id(), "sql": ["HOUR(interval_metrics.interval_start)"], "display_name": "Hour of day", "instruction": ["Group by hour (0-23) for intraday patterns."], "synonyms": ["hour", "time of day", "intraday"]},
    {"id": _id(), "sql": ["DAYOFWEEK(interval_metrics.interval_date)"], "display_name": "Day of week", "instruction": ["Group by day of week (1=Sunday, 7=Saturday)."], "synonyms": ["day of week", "weekday", "DOW"]},
    {"id": _id(), "sql": ["interval_metrics.interval_date"], "display_name": "Date", "instruction": ["Group by date for daily trends."], "synonyms": ["date", "day"]},
]

# SQL snippets: measures (contact center KPIs)
sql_measures = [
    {"id": _id(), "sql": ["SUM(interval_metrics.offered)"], "display_name": "Total offered", "instruction": ["Total interactions offered (volume)."], "synonyms": ["offered", "volume", "total calls"]},
    {"id": _id(), "sql": ["SUM(interval_metrics.handled)"], "display_name": "Total handled", "instruction": ["Total interactions handled/answered."], "synonyms": ["handled", "answered"]},
    {"id": _id(), "sql": ["SUM(interval_metrics.abandoned)"], "display_name": "Total abandoned", "instruction": ["Total abandoned interactions."], "synonyms": ["abandoned", "dropped"]},
    {"id": _id(), "sql": ["ROUND(SUM(interval_metrics.abandoned) * 100.0 / NULLIF(SUM(interval_metrics.offered), 0), 2)"], "display_name": "Abandon rate %", "instruction": ["Abandon rate as percentage of offered."], "synonyms": ["abandon rate", "abandonment"]},
    {"id": _id(), "sql": ["ROUND(SUM(interval_metrics.total_wait_time_sec) * 1.0 / NULLIF(SUM(interval_metrics.handled), 0), 1)"], "display_name": "ASA (seconds)", "instruction": ["Average Speed of Answer in seconds."], "synonyms": ["ASA", "average speed of answer", "wait time"]},
    {"id": _id(), "sql": ["ROUND(SUM(interval_metrics.service_level_met) * 100.0 / NULLIF(SUM(interval_metrics.handled), 0), 2)"], "display_name": "Service level %", "instruction": ["Percentage of calls answered within service level threshold."], "synonyms": ["service level", "SL", "SLA"]},
    {"id": _id(), "sql": ["ROUND((SUM(interval_metrics.total_talk_time_sec) + SUM(interval_metrics.total_hold_time_sec) + SUM(interval_metrics.total_wrap_time_sec)) * 1.0 / NULLIF(SUM(interval_metrics.handled), 0), 1)"], "display_name": "AHT (seconds)", "instruction": ["Average Handle Time = talk + hold + wrap."], "synonyms": ["AHT", "average handle time", "handle time"]},
    {"id": _id(), "sql": ["MAX(interval_metrics.longest_wait_time_sec)"], "display_name": "Longest wait (seconds)", "instruction": ["Longest wait time in the period."], "synonyms": ["longest wait", "max wait"]},
]

# Example question/SQL pairs
example_question_sqls = [
    {"id": _id(), "question": ["What was abandon rate by queue and hour for the last 7 days?"], "sql": [f"SELECT q.queue_name, HOUR(i.interval_start) AS hour, ROUND(SUM(i.abandoned) * 100.0 / NULLIF(SUM(i.offered), 0), 2) AS abandon_rate_pct FROM {INTERVAL_METRICS_TABLE} i JOIN {QUEUES_TABLE} q ON i.queue_id = q.queue_id WHERE i.interval_date >= DATE_SUB(CURRENT_DATE(), 7) GROUP BY q.queue_name, HOUR(i.interval_start) ORDER BY q.queue_name, hour"]},
    {"id": _id(), "question": ["Which queues or skills missed our service level target yesterday?"], "sql": [f"SELECT q.queue_name, q.skill_group, ROUND(SUM(i.service_level_met) * 100.0 / NULLIF(SUM(i.handled), 0), 2) AS actual_sl_pct, MAX(t.target_service_level_pct) AS target_sl_pct FROM {INTERVAL_METRICS_TABLE} i JOIN {QUEUES_TABLE} q ON i.queue_id = q.queue_id LEFT JOIN {SLA_TARGETS_TABLE} t ON i.queue_id = t.queue_id WHERE i.interval_date = DATE_SUB(CURRENT_DATE(), 1) GROUP BY q.queue_name, q.skill_group HAVING ROUND(SUM(i.service_level_met) * 100.0 / NULLIF(SUM(i.handled), 0), 2) < MAX(t.target_service_level_pct) ORDER BY actual_sl_pct"]},
    {"id": _id(), "question": ["How did total offered interactions trend by channel vs the prior month?"], "sql": [f"SELECT i.channel, DATE_TRUNC('week', i.interval_date) AS week, SUM(i.offered) AS total_offered FROM {INTERVAL_METRICS_TABLE} i WHERE i.interval_date >= DATE_SUB(CURRENT_DATE(), 60) GROUP BY i.channel, DATE_TRUNC('week', i.interval_date) ORDER BY week, channel"]},
    {"id": _id(), "question": ["What were the top 10 intervals by volume last week?"], "sql": [f"SELECT interval_start, queue_id, site_id, channel, offered FROM {INTERVAL_METRICS_TABLE} WHERE interval_date >= DATE_SUB(CURRENT_DATE(), 7) ORDER BY offered DESC LIMIT 10"]},
    {"id": _id(), "question": ["Compare ASA and abandon rate for voice vs chat for the last 30 days."], "sql": [f"SELECT channel, ROUND(SUM(total_wait_time_sec) * 1.0 / NULLIF(SUM(handled), 0), 1) AS asa_sec, ROUND(SUM(abandoned) * 100.0 / NULLIF(SUM(offered), 0), 2) AS abandon_rate_pct FROM {INTERVAL_METRICS_TABLE} WHERE interval_date >= DATE_SUB(CURRENT_DATE(), 30) AND channel IN ('voice', 'chat') GROUP BY channel"]},
    {"id": _id(), "question": ["Show volume, ASA, and abandon by site or vendor for last week."], "sql": [f"SELECT s.site_name, s.vendor_name, SUM(i.offered) AS total_offered, ROUND(SUM(i.total_wait_time_sec) * 1.0 / NULLIF(SUM(i.handled), 0), 1) AS asa_sec, ROUND(SUM(i.abandoned) * 100.0 / NULLIF(SUM(i.offered), 0), 2) AS abandon_rate_pct FROM {INTERVAL_METRICS_TABLE} i JOIN {SITES_TABLE} s ON i.site_id = s.site_id WHERE i.interval_date >= DATE_SUB(CURRENT_DATE(), 7) GROUP BY s.site_name, s.vendor_name ORDER BY total_offered DESC"]},
    {"id": _id(), "question": ["Which queues had the largest week-over-week increase in abandons?"], "sql": [f"WITH this_week AS (SELECT queue_id, SUM(abandoned) AS abandons FROM {INTERVAL_METRICS_TABLE} WHERE interval_date >= DATE_SUB(CURRENT_DATE(), 7) GROUP BY queue_id), last_week AS (SELECT queue_id, SUM(abandoned) AS abandons FROM {INTERVAL_METRICS_TABLE} WHERE interval_date >= DATE_SUB(CURRENT_DATE(), 14) AND interval_date < DATE_SUB(CURRENT_DATE(), 7) GROUP BY queue_id) SELECT q.queue_name, tw.abandons AS this_week, lw.abandons AS last_week, tw.abandons - COALESCE(lw.abandons, 0) AS increase FROM this_week tw JOIN {QUEUES_TABLE} q ON tw.queue_id = q.queue_id LEFT JOIN last_week lw ON tw.queue_id = lw.queue_id ORDER BY increase DESC LIMIT 10"]},
    {"id": _id(), "question": ["What is the distribution of handle time for voice interactions last month?"], "sql": [f"SELECT CASE WHEN handle_time_sec < 180 THEN '0-3 min' WHEN handle_time_sec < 300 THEN '3-5 min' WHEN handle_time_sec < 480 THEN '5-8 min' WHEN handle_time_sec < 600 THEN '8-10 min' ELSE '10+ min' END AS handle_time_bucket, COUNT(*) AS interaction_count, ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 2) AS pct FROM {INTERACTIONS_TABLE} WHERE channel = 'voice' AND interaction_date >= DATE_SUB(CURRENT_DATE(), 30) AND was_abandoned = FALSE GROUP BY CASE WHEN handle_time_sec < 180 THEN '0-3 min' WHEN handle_time_sec < 300 THEN '3-5 min' WHEN handle_time_sec < 480 THEN '5-8 min' WHEN handle_time_sec < 600 THEN '8-10 min' ELSE '10+ min' END ORDER BY handle_time_bucket"]},
    {"id": _id(), "question": ["List queues with rising ASA over the last 14 days vs the prior 14 days."], "sql": [f"WITH recent AS (SELECT queue_id, ROUND(SUM(total_wait_time_sec) * 1.0 / NULLIF(SUM(handled), 0), 1) AS asa_sec FROM {INTERVAL_METRICS_TABLE} WHERE interval_date >= DATE_SUB(CURRENT_DATE(), 14) GROUP BY queue_id), prior AS (SELECT queue_id, ROUND(SUM(total_wait_time_sec) * 1.0 / NULLIF(SUM(handled), 0), 1) AS asa_sec FROM {INTERVAL_METRICS_TABLE} WHERE interval_date >= DATE_SUB(CURRENT_DATE(), 28) AND interval_date < DATE_SUB(CURRENT_DATE(), 14) GROUP BY queue_id) SELECT q.queue_name, r.asa_sec AS recent_asa, p.asa_sec AS prior_asa, r.asa_sec - COALESCE(p.asa_sec, 0) AS asa_change FROM recent r JOIN {QUEUES_TABLE} q ON r.queue_id = q.queue_id LEFT JOIN prior p ON r.queue_id = p.queue_id WHERE r.asa_sec > COALESCE(p.asa_sec, 0) ORDER BY asa_change DESC"]},
]
example_question_sqls = sorted(example_question_sqls, key=lambda x: x["id"])

# Benchmarks (ground truth for validation)
benchmarks_questions = [
    {"id": _id(), "question": ["What was the total abandon rate for the last 7 days?"], "answer": [{"format": "SQL", "content": [f"SELECT ROUND(SUM(abandoned) * 100.0 / NULLIF(SUM(offered), 0), 2) AS abandon_rate_pct FROM {INTERVAL_METRICS_TABLE} WHERE interval_date >= DATE_SUB(CURRENT_DATE(), 7)"]}]},
    {"id": _id(), "question": ["What is the ASA for voice calls yesterday?"], "answer": [{"format": "SQL", "content": [f"SELECT ROUND(SUM(total_wait_time_sec) * 1.0 / NULLIF(SUM(handled), 0), 1) AS asa_sec FROM {INTERVAL_METRICS_TABLE} WHERE interval_date = DATE_SUB(CURRENT_DATE(), 1) AND channel = 'voice'"]}]},
    {"id": _id(), "question": ["Which queues missed service level target yesterday?"], "answer": [{"format": "SQL", "content": [f"SELECT q.queue_name, ROUND(SUM(i.service_level_met) * 100.0 / NULLIF(SUM(i.handled), 0), 2) AS actual_sl_pct FROM {INTERVAL_METRICS_TABLE} i JOIN {QUEUES_TABLE} q ON i.queue_id = q.queue_id LEFT JOIN {SLA_TARGETS_TABLE} t ON i.queue_id = t.queue_id WHERE i.interval_date = DATE_SUB(CURRENT_DATE(), 1) GROUP BY q.queue_name HAVING ROUND(SUM(i.service_level_met) * 100.0 / NULLIF(SUM(i.handled), 0), 2) < MAX(t.target_service_level_pct)"]}]},
    {"id": _id(), "question": ["Total handled interactions by channel last week"], "answer": [{"format": "SQL", "content": [f"SELECT channel, SUM(handled) AS total_handled FROM {INTERVAL_METRICS_TABLE} WHERE interval_date >= DATE_SUB(CURRENT_DATE(), 7) GROUP BY channel ORDER BY total_handled DESC"]}]},
    {"id": _id(), "question": ["Top 5 intervals by volume yesterday"], "answer": [{"format": "SQL", "content": [f"SELECT interval_start, queue_id, offered FROM {INTERVAL_METRICS_TABLE} WHERE interval_date = DATE_SUB(CURRENT_DATE(), 1) ORDER BY offered DESC LIMIT 5"]}]},
]
benchmarks_questions = sorted(benchmarks_questions, key=lambda x: x["id"])

# API requires all id-bearing arrays sorted by id
sql_filters = sorted(sql_filters, key=lambda x: x["id"])
sql_expressions = sorted(sql_expressions, key=lambda x: x["id"])
sql_measures = sorted(sql_measures, key=lambda x: x["id"])

sample_questions = [
    {"id": _id(), "question": ["What was abandon rate by queue and hour for the last 7 days?"]},
    {"id": _id(), "question": ["Which queues or skills missed our service level target yesterday?"]},
    {"id": _id(), "question": ["How did total offered interactions trend by channel vs the prior month?"]},
    {"id": _id(), "question": ["What were the top 10 intervals by volume last week?"]},
    {"id": _id(), "question": ["Compare ASA and abandon rate for voice vs chat for the last 30 days."]},
    {"id": _id(), "question": ["Show volume, ASA, and abandon by site or vendor for last week."]},
    {"id": _id(), "question": ["For Medicare Advantage, how do SLA metrics compare across queues?"]},
    {"id": _id(), "question": ["Which queues had the largest week-over-week increase in abandons?"]},
    {"id": _id(), "question": ["What is the distribution of handle time for voice calls last month (p50 / p90)?"]},
    {"id": _id(), "question": ["List queues with rising ASA over the last 14 days vs the prior 14 days."]},
]
sample_questions = sorted(sample_questions, key=lambda x: x["id"])

text_instructions_list = [{"id": _id(), "content": [text_instructions]}]
text_instructions_list = sorted(text_instructions_list, key=lambda x: x["id"])

serialized_space = {
    "version": 2,
    "config": {"sample_questions": sample_questions},
    "data_sources": {
        "tables": tables_sorted,
        "metric_views": metric_views_list,
    },
    "instructions": {
        "text_instructions": text_instructions_list,
        "example_question_sqls": example_question_sqls,
        "join_specs": join_specs,
        "sql_snippets": {"filters": sql_filters, "expressions": sql_expressions, "measures": sql_measures},
    },
    "benchmarks": {"questions": benchmarks_questions},
}

payload = {
    "title": GENIE_DISPLAY_NAME,
    "description": GENIE_DESCRIPTION,
    "warehouse_id": WAREHOUSE_ID,
    "serialized_space": json.dumps(serialized_space)
}

response = w.api_client.do("POST", "/api/2.0/genie/spaces", body=payload)
GENIE_SPACE_ID = response.get("space_id")
print(f"Genie Space created: {GENIE_SPACE_ID}")

# COMMAND ----------

# Save genie_space_id to config_genie
spark.sql(f"USE CATALOG {CATALOG}")
spark.sql(f"USE SCHEMA {SCHEMA}")
spark.sql(f"""
MERGE INTO {CONFIG_TABLE} t
USING (
  SELECT 'genie_space_id' as config_key, '{GENIE_SPACE_ID}' as config_value, current_timestamp() as created_at
) s
ON t.config_key = s.config_key
WHEN MATCHED THEN UPDATE SET t.config_value = s.config_value, t.created_at = s.created_at
WHEN NOT MATCHED THEN INSERT (config_key, config_value, created_at) VALUES (s.config_key, s.config_value, s.created_at)
""")
print(f"Genie space ID saved to {CONFIG_TABLE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Done
# MAGIC
# MAGIC Your Contact Center Operations Genie room is ready!
# MAGIC
# MAGIC **Next steps:**
# MAGIC 1. Open the Genie room in Databricks
# MAGIC 2. Try sample questions like "What was abandon rate by queue for the last 7 days?"
# MAGIC 3. Refine instructions using `GENIE_ROOM_COMPLETE_GUIDE.md`
# MAGIC 4. Add benchmarks with ground truth SQL for validation
# MAGIC
# MAGIC **If using with an app:** Grant **Can Run** on the Genie space to the app's service principal.
