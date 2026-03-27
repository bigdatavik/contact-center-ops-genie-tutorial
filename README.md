# Contact Center Operations & SLAs - Genie Room Tutorial

A complete Databricks Genie room for **contact center operations analytics**: queues, routing/skills, channels, interval-level volume, ASA, abandon rate, service level, and handle-time patterns.

## Quick Start

1. **Edit configuration** in `One_Notebook_Genie_Room_Setup.py`:
   - Set `WAREHOUSE_ID` to your SQL Warehouse ID
   - Optionally adjust `CATALOG` and `SCHEMA`

2. **Deploy the bundle**:
   ```bash
   databricks bundle deploy -t staging --profile fevm
   ```

3. **Run the notebook** from the Databricks workspace to create:
   - 5 tables with synthetic data
   - 1 metric view
   - Configured Genie space with joins, snippets, and benchmarks

4. **Open the Genie room** and try questions like:
   - "What was abandon rate by queue for the last 7 days?"
   - "Which queues missed service level target yesterday?"
   - "Compare ASA and abandon rate for voice vs chat"

## Project Structure

```
contact_center_ops_genie_tutorial/
├── README.md                        # This file
├── .gitignore                       # Excludes linkedin/, docs/, .databricks/, etc.
├── databricks.yml                   # Asset Bundle configuration
├── One_Notebook_Genie_Room_Setup.py # Main setup notebook
├── GENIE_ROOM_COMPLETE_GUIDE.md     # Detailed configuration guide
├── docs/
│   └── prompts/
│       └── gemini_image_prompts.md  # Image generation prompts
└── linkedin/                        # LinkedIn content (gitignored)
    ├── linkedin_post.md
    └── linkedin_article.md
```

## Data Model

| Table | Purpose | Grain |
|-------|---------|-------|
| **queues** | Reference: queues, skills, routing groups | 1 row per queue |
| **sites** | Reference: sites, vendors, locations | 1 row per site |
| **interval_metrics** | Fact: 30-min operational metrics | 1 row per interval × queue × site |
| **interactions** | Fact: individual interaction detail | 1 row per interaction |
| **sla_targets** | Reference: SLA thresholds | 1 row per queue × channel |
| **mv_contact_center_ops** | Metric view for KPIs | Aggregated dimensions |

## Key Metrics

- **ASA (Average Speed of Answer)**: `SUM(total_wait_time_sec) / SUM(handled)`
- **Abandon Rate %**: `SUM(abandoned) * 100 / SUM(offered)`
- **Service Level %**: `SUM(service_level_met) * 100 / SUM(handled)`
- **AHT (Average Handle Time)**: `(talk + hold + wrap) / handled`

## Use Cases

| Team | Questions |
|------|-----------|
| **Operations** | Queue volume, interval trends, peak analysis |
| **WFM** | Intraday patterns, staffing efficiency |
| **Service Levels** | ASA, abandon, SL vs targets |
| **Capacity Planning** | Channel mix, volume forecasting |
| **Vendor Oversight** | Site/vendor SLA compliance |

## Scope

**In scope:**
- Contact-center operations and service delivery
- Queues, skills/routing groups, sites/vendors, channels
- Interval-level volume, ASA, abandon rate, service level, handle time

**Out of scope:**
- Clinical quality metrics, survey-based experience scores
- Journey orchestration, marketing attribution
- Agent coaching scorecards, QM evaluation detail, workforce adherence

## Related Resources

- [GENIE_ROOM_COMPLETE_GUIDE.md](./GENIE_ROOM_COMPLETE_GUIDE.md) - Full configuration guide
- [Databricks Genie Documentation](https://docs.databricks.com/genie/index.html)

## License

Internal use only. Synthetic data for demonstration purposes.
