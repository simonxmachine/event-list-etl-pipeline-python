<p align="center">
  <img src="https://img.shields.io/badge/Python-3.13-3776AB?style=for-the-badge&logo=python&logoColor=white" alt="Python" />
  <img src="https://img.shields.io/badge/PostgreSQL-PostGIS-336791?style=for-the-badge&logo=postgresql" alt="PostgreSQL" />
  <img src="https://img.shields.io/badge/OpenAI-GPT--4-412991?style=for-the-badge&logo=openai" alt="OpenAI" />
  <img src="https://img.shields.io/badge/Supabase-Database-3ECF8E?style=for-the-badge&logo=supabase" alt="Supabase" />
</p>

<h1 align="center">🎫 Event Discovery/Classification ETL Pipeline</h1>

<p align="center">
  <strong>Production-grade data pipeline processing 100,000+ events with AI-powered classification</strong>
</p>

<p align="center">
  <a href="#architecture">Architecture</a> •
  <a href="#core-components">Core Components</a> •
  <a href="#ai-classification">AI Classification</a> •
  <a href="#performance">Performance</a>
</p>

---

## 📌 Overview

A high-performance ETL (Extract, Transform, Load) pipeline designed to aggregate, classify, and store nationwide event data at scale. The system processes **100,000+ events** from the Ticketmaster Discovery API, applies **AI-powered classification**, and loads enriched data into a PostGIS-enabled PostgreSQL database.

### Key Metrics

| Metric                     | Value                          |
| -------------------------- | ------------------------------ |
| Events Processed Daily     | 60,000+                        |
| AI Classification Accuracy | 95%+                           |
| API Rate Optimization      | 5,000 calls/day managed        |
| Database Upsert Speed      | 1,000 records/batch            |
| Geographic Coverage        | All 50 US States               |
| Processing Modes           | Full sync, incremental updates |

---

## 🏗️ Architecture

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                           EVENT ETL PIPELINE                                │
│                                                                             │
│  ┌──────────────────┐      ┌──────────────────┐      ┌──────────────────┐   │
│  │   DATA SOURCES   │      │   ORCHESTRATOR   │      │   DATA SINKS     │   │
│  │                  │      │                  │      │                  │   │
│  │  Ticketmaster    │─────▶│  EventPipeline   │─────▶│  PostgreSQL      │   │
│  │  Discovery API   │      │  Controller      │      │  + PostGIS       │   │
│  │                  │      │                  │      │                  │   │
│  │  • 60K+ events   │      │  • Batch mgmt    │      │  • Spatial index │   │
│  │  • Rate limiting │      │  • Memory mgmt   │      │  • JSONB fields  │   │
│  │  • Pagination    │      │  • Error recovery│      │  • Upsert logic  │   │
│  └──────────────────┘      └────────┬─────────┘      └──────────────────┘   │
│                                     │                                       │
│                    ┌────────────────┴────────────────┐                      │
│                    │                                 │                      │
│           ┌────────▼────────┐             ┌─────────▼─────────┐             │
│           │  PRE-PROCESSOR  │             │  AI CLASSIFIER    │             │
│           │                 │             │                   │             │
│           │ • Deduplication │             │ • Category        │             │
│           │ • Field extract │             │ • Genre/Subgenre  │             │
│           │ • Validation    │             │ • Age requirement │             │
│           │ • Normalization │             │ • Price estimate  │             │
│           │ • Hash compare  │             │ • OpenAI GPT-4    │             │
│           └─────────────────┘             └───────────────────┘             │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                        MONITORING & NOTIFICATIONS                           │
│  ┌───────────────────────────────────────────────────────────────────────┐  │
│  │  • Email summaries (Resend)  • Structured logging  • Error tracking   │  │
│  │  • Batch progress reports    • API quota alerts    • Warning capture  │  │
│  └───────────────────────────────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## 🧩 Core Components

### 1. Event Pipeline Controller (`event_pipeline_controller.py`)

The main orchestrator that manages the entire ETL workflow with streaming batch processing.

```python
# Conceptual flow (not actual implementation)
class EventPipelineController:
    """
    Orchestrates event fetching, classification, and database operations.

    Features:
    - Streaming batch processing for 60K+ events
    - Memory-efficient chunked operations
    - Automatic resume on interruption
    - Rate limit management (5,000 API calls/day)
    """

    def run(self, days_ahead: int = 45, max_events: Optional[int] = None):
        """
        Main execution loop:
        1. Fetch events in batches (2,000 events/batch)
        2. Pre-classify: identify new vs. existing vs. unchanged
        3. AI classification for onSale events
        4. Upsert to database (1,000 records/chunk)
        5. Send email summary
        """
```

**Key Capabilities:**

- **Streaming Architecture**: Processes data in 2,000-event batches to manage memory
- **Intelligent Caching**: Pre-classification layer avoids redundant API calls
- **Graceful Interruption**: Saves progress on Ctrl+C, sends summary email
- **Email Reporting**: HTML summaries via Resend with classification stats

---

### 2. API Data Extractor (`ticketmaster_extractor.py`)

Handles all interactions with the Ticketmaster Discovery API.

```python
# Conceptual flow
class TicketmasterExtractor:
    """
    Robust API client with rate limiting and pagination.

    Features:
    - Automatic rate limiting (5 req/sec)
    - Date range splitting (morning/afternoon/evening intervals)
    - 1000-event pagination limit handling
    - Request counting for daily quota management
    """

    def get_date_ranges(self, start_date, end_date) -> List[Tuple]:
        """Split date range into 3 intervals per day to avoid API limits."""

    def extract_raw_event_data(self, event: Dict) -> Optional[Dict]:
        """Extract and validate 30+ fields from raw API response."""
```

**Extracted Fields:**
| Category | Fields |
|----------|--------|
| **Event** | id, name, description, url, images, status_code |
| **Dates** | start_local_date, start_local_time, end_date, timezone |
| **Venue** | name, address, city, state, postal_code, lat/lng |
| **Classification** | segment, genre, subgenre |
| **Pricing** | price_ranges (JSONB array) |
| **Details** | box_office_info, general_info, parking_detail |

---

### 3. Pre-Classification Layer (`event_change_detector.py`)

Intelligent cross-checker that determines which events need processing.

```python
# Conceptual flow
class EventChangeDetector:
    """
    Compares incoming events against database state.

    Optimizations:
    - SHA-256 hash comparison for change detection
    - Selective field comparison (8 key fields)
    - Avoids unnecessary AI calls for unchanged events
    """

    def check_batch(self, events: List[Dict]) -> Dict[str, List[Dict]]:
        """
        Categorize events into:
        - new_events: Not in DB → insert + classify
        - events_to_classify: Data changed or missing classification
        - events_to_update: Data changed but already classified
        - events_to_skip: Unchanged → no DB operation
        """
```

**Change Detection Logic:**

```
┌─────────────────────────────────────────────────────────────────────┐
│                    PRE-CLASSIFICATION DECISION TREE                 │
├─────────────────────────────────────────────────────────────────────┤
│                                                                     │
│  Event ID exists in DB?                                             │
│  ├── NO  → NEW EVENT → Classify if onSale → Insert                  │
│  └── YES → Compare hash of 8 tracked fields                         │
│            ├── CHANGED → Re-classify if onSale → Update             │
│            └── UNCHANGED → Has classification?                      │
│                           ├── YES → SKIP (no DB operation)          │
│                           └── NO  → Classify if onSale              │
│                                                                     │
└─────────────────────────────────────────────────────────────────────┘
```

---

### 4. AI Event Classifier (`ai_event_classifier.py`)

GPT-4 powered classification engine with hierarchical category/genre taxonomy.

```python
# Conceptual flow
class AIEventClassifier:
    """
    AI-powered event classification using OpenAI GPT-4.1-nano.

    Features:
    - 6 primary categories
    - 20+ genre options per category
    - Age requirement extraction (regex + AI fallback)
    - Price estimation with confidence levels
    - Retry logic with exponential backoff
    """

    def classify_event(self, event_data: Dict) -> Dict:
        """
        Returns:
        - category: One of 6 primary categories
        - genre: Category-specific genre
        - subgenre: Optional refinement
        - age: Age requirement (0 = All ages, 18+, 21+, etc.)
        - start_price: Integer or estimated (~XX)
        """
```

---

## 🤖 AI Classification

### Category Taxonomy

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                         EVENT CLASSIFICATION SCHEMA                         │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  🎵 Music                    🏆 Sports                 🎭 Art & Theatre     │
│  ├── Rock                    ├── Basketball            ├── Theatre          │
│  ├── Hip-Hop/Rap             ├── Baseball              ├── Comedy           │
│  ├── Pop                     ├── Football              ├── Musical          │
│  ├── Country                 ├── Hockey                ├── Dance            │
│  ├── Jazz                    ├── Soccer                ├── Opera            │
│  ├── R&B                     ├── Wrestling             ├── Magic & Illusion │
│  ├── Dance/Electronic        ├── Motorsports           └── ... (10+ more)   │
│  └── ... (15+ more)          └── ... (15+ more)                             │
│                                                                             │
│  🤝 Networking               👨‍👩‍👧 Family                🎪 Fairs & Festivals│
│  ├── Food & Drink            ├── Children's Music      ├── Food & Drink     │
│  ├── Business                ├── Children's Theatre    ├── Music            │
│  ├── Dating                  ├── Circus Acts           ├── Cultural         │
│  ├── Group Activities        ├── Magic & Illusion      ├── Community        │
│  └── ... (5+ more)           └── ... (6+ more)         └── ... (8+ more)    │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

### Classification Pipeline

```python
# Multi-stage classification with validation
def classify_event(event_data):
    """
    Stage 1: Direct Segment Mapping
    - Music → Music
    - Arts & Theatre → Art & Theatre
    - Sports → Sports

    Stage 2: AI Classification (if needed)
    - Build context from event_name, venue, description
    - Call GPT-4.1-nano with structured prompt
    - Parse JSON response with retry logic

    Stage 3: Validation & Normalization
    - Ensure genre matches category options
    - Validate subgenre ≠ genre ≠ category
    - Normalize age to valid tiers (All ages, 8+, 18+, 21+)
    - Extract/estimate price
    """
```

### Age Extraction Strategy

1. **Regex Extraction** (High priority)

   - Pattern matching: `21+`, `18 and over`, `(16+)`, `All Ages`
   - Check event_name first, then general_info

2. **AI Inference** (Fallback)

   - Venue type: Bar/Club → 21+
   - Genre signals: Hip-Hop/Metal → 18-21+
   - Category: Family/Sports → All ages

3. **Context-Based Default**
   - Music (non-family genres) → 21+
   - Sports/Family/Fairs → All ages
   - Networking at bars → 21+

---

## 🗄️ Database Schema

### Target Table Structure

```sql
-- Simplified schema for all_events table
CREATE TABLE all_events (
    -- Primary Key
    id                  TEXT PRIMARY KEY,

    -- Event Details
    event_name          TEXT NOT NULL,
    description         TEXT,
    url                 TEXT,
    images              JSONB NOT NULL DEFAULT '[]',
    status_code         TEXT,

    -- Date/Time
    start_local_date    DATE NOT NULL,
    start_local_time    TIME,
    start_date_time     TIMESTAMPTZ,
    end_local_date      DATE,
    end_local_time      TIME,
    timezone            TEXT NOT NULL DEFAULT 'America/New_York',

    -- Venue
    venue_name          TEXT NOT NULL,
    venue_address       TEXT,
    venue_city          TEXT NOT NULL,
    venue_state         TEXT NOT NULL,
    postal_code         TEXT,
    longitude           TEXT,
    latitude            TEXT,
    geometry            GEOMETRY(POINT, 4326),  -- PostGIS

    -- Original Classification (from API)
    segment             TEXT,
    genre               TEXT,
    subgenre            TEXT,

    -- AI Classification
    id_category         TEXT,
    id_genre            TEXT,
    id_subgenre         TEXT,
    id_age              INTEGER,
    id_start_price      INTEGER,

    -- Pricing & Info
    price_ranges        JSONB,
    box_office_info     JSONB,
    general_info        JSONB,
    parking_detail      TEXT,

    -- Metadata
    created_at          TIMESTAMPTZ DEFAULT NOW(),
    updated_at          TIMESTAMPTZ DEFAULT NOW()
);

-- Spatial index for location-based queries
CREATE INDEX idx_events_geometry ON all_events USING GIST(geometry);

-- Composite indexes for common filters
CREATE INDEX idx_events_state_date ON all_events(venue_state, start_local_date);
CREATE INDEX idx_events_category_date ON all_events(id_category, start_local_date);
```

### PostGIS Integration

```python
def calculate_geometry(latitude: str, longitude: str) -> Optional[str]:
    """
    Convert lat/lng to PostGIS-compatible WKB hex format.

    Uses Shapely for geometry creation:
    Point(longitude, latitude).wkb_hex

    Enables:
    - ST_DWithin for radius searches
    - ST_Distance for sorting by proximity
    - GIST indexing for O(log n) spatial queries
    """
```

---

## ⚡ Performance Optimizations

### Memory Management

| Strategy               | Implementation                                            |
| ---------------------- | --------------------------------------------------------- |
| **Streaming Batches**  | Process 2,000 events at a time, clear after DB push       |
| **Garbage Collection** | Explicit `gc.collect()` after each batch                  |
| **Chunked Upserts**    | Database operations in 1,000-record chunks                |
| **Lazy Loading**       | Pre-classification cache loaded per-event, not full table |

### API Rate Optimization

```python
# Rate limiting strategy
class RateLimiter:
    """
    - 5 requests/second (200ms minimum between calls)
    - 5,000 requests/day quota tracking
    - Automatic retry on 429 (Too Many Requests)
    - Date range splitting to avoid 1000-event pagination limits
    """

    # Date range strategy: 3 intervals per day
    # Morning:   00:00:00 - 12:00:00
    # Afternoon: 12:00:01 - 18:00:00
    # Evening:   18:00:01 - 23:59:59
```

### Pre-Classification Efficiency

```
Without Pre-Classification:
┌────────────────────────────────────────────────────┐
│  60,000 events → 60,000 AI calls → $$$$$           │
└────────────────────────────────────────────────────┘

With Pre-Classification:
┌────────────────────────────────────────────────────┐
│  60,000 events                                      │
│  ├── 45,000 unchanged → SKIP (0 AI calls)          │
│  ├── 10,000 non-onSale → UPDATE only (0 AI calls)  │
│  └── 5,000 need classification → 5,000 AI calls    │
│                                                     │
│  Result: 92% reduction in AI API costs             │
└────────────────────────────────────────────────────┘
```

---

## 📧 Monitoring & Alerts

### Email Summary System

The pipeline generates HTML email reports via Resend:

```
┌─────────────────────────────────────────────────────────────────┐
│  ✅ Event Pipeline Summary                                      │
├─────────────────────────────────────────────────────────────────┤
│  Status: COMPLETE                                               │
│  Date Range: 2025-01-05 to 2025-02-19                           │
│  Mode: FULL (no limit)                                          │
├─────────────────────────────────────────────────────────────────┤
│  📊 Event Collection                                            │
│  ├── Total Fetched: 58,234                                      │
│  ├── New Events: 12,456                                         │
│  ├── Updated: 3,892                                             │
│  └── Skipped (unchanged): 41,886                                │
├─────────────────────────────────────────────────────────────────┤
│  🤖 AI Classification                                           │
│  ├── Events Classified: 8,234                                   │
│  ├── Success Rate: 97.2%                                        │
│  └── Failures: 231                                              │
├─────────────────────────────────────────────────────────────────┤
│  📡 API Usage                                                   │
│  ├── Calls Made: 3,847 / 5,000                                  │
│  └── Remaining: 1,153                                           │
└─────────────────────────────────────────────────────────────────┘
```

### Structured Logging

```python
# Log levels and outputs
logging.FileHandler('pipeline.log')      # All logs
MarkdownWarningHandler('warnings.md')    # Warnings only (human-readable)
ClassificationLogHandler()               # AI errors for email inclusion
```

---

## 🛠️ Tech Stack

| Category            | Technologies                    |
| ------------------- | ------------------------------- |
| **Language**        | Python 3.13                     |
| **Database**        | PostgreSQL + PostGIS (Supabase) |
| **AI/ML**           | OpenAI GPT-4.1-nano             |
| **Geospatial**      | Shapely, GeoPandas              |
| **HTTP Client**     | Requests, HTTPX                 |
| **Data Processing** | Pandas, NumPy                   |
| **Email**           | Resend                          |
| **Infrastructure**  | Linux VM (Digital Ocean)        |
| **Scheduling**      | Cron + Systemd                  |

---

## 📁 Project Structure

```
event-etl-pipeline/
├── event_pipeline_controller.py    # Main orchestrator
├── ticketmaster_extractor.py       # API client with rate limiting
├── event_change_detector.py        # Pre-classification layer
├── ai_event_classifier.py          # GPT-4 classification engine
├── database_operations.py          # Supabase/PostGIS operations
├── config/
│   ├── openai_config.py           # AI model settings
│   └── classification_schema.py   # Category/genre taxonomy
├── utils/
│   ├── logging_handlers.py        # Custom log formatters
│   └── email_templates.py         # HTML email generators
├── tests/
│   ├── test_classifier.py
│   └── test_change_detector.py
├── requirements.txt
└── README.md
```

---

## 🚀 Usage

```bash
# Full sync (all events, no limit)
python event_pipeline_controller.py --days_ahead 45

# Test mode (limited events)
python event_pipeline_controller.py --max_events 1000

# Incremental update (only new/changed)
python event_pipeline_controller.py --incremental
```

### Environment Variables

```bash
TICKETMASTER_API_KEY=your_key
OPENAI_API_KEY=your_key
SUPABASE_URL=your_url
SUPABASE_KEY=your_key
RESEND_API_KEY=your_key
```

---

## 📈 Future Roadmap

- [ ] **Multi-Source Aggregation**: DICE, Universe, AXS APIs
- [ ] **Real-time Updates**: WebSocket event streaming
- [ ] **ML Price Prediction**: Demand-based price forecasting
- [ ] **Duplicate Detection**: Cross-source event matching
- [ ] **Auto-Scaling**: Kubernetes deployment for peak loads

---

## 👤 Author

**Simon** — Full-Stack Engineer & AWS Solutions Architect

- Building production ETL systems with emphasis on efficiency, reliability, and cost optimization
- 5+ years experience in Python, PostgreSQL, data pipelines, and ML integration

---

<p align="center">
  <strong>🎫 Powering Event Discovery at Scale 🎫</strong>
</p>
