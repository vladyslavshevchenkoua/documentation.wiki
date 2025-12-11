## Context

Need to implement a centralized audit logging system that can capture, store, and query security-relevant events across multiple services including many services on different languages. The solution must provide immutable, tamper-evident logging with high throughput capabilities while integrating with our existing infrastructure.

### Requirements Summary

**Functional Requirements:**
- Immutability: Audit logs must never be modified or deleted
- Completeness: All security-relevant events must be logged
- Accuracy: Logs must be synchronized with actual events
- Integrity: Logs should be tamper-evident
- Querying: Support filtering by user, time range, action, resource, partner, service
- Retention: Configurable retention policies (support years of logs)
- Real-time logging: Near real-time capture of events
- Correlation: Ability to trace related events across services

**Non-Functional Requirements:**
- Performance: <10ms overhead on application performance
- Availability: 99.9%+ uptime; logging failures shouldn't break applications
- Throughput: Handle 10,000+ events/sec
- Reliability: No log loss; async with guaranteed delivery
- Security: Encrypted in transit and at rest; access controls
- Storage: Efficient indexing, backups, and potential replication

## Decision

We need to select an architecture for centralized audit logging that balances operational overhead, performance requirements, and integration with existing infrastructure.

## Recommended Audit Log Fields

### Core Identity Fields
- `timestamp`: ISO 8601 timestamp with timezone
- `eventId`: Unique identifier for the event (UUID)
- `userId`: User identifier performing the action
- `userEmail`: User email address
- `actorType`: Type of actor (user, service, system)
- `sessionId`: Session identifier for correlation

### Event Details Fields
- `action`: Action performed (login, create, update, delete, access)
- `resource`: Resource type being acted upon
- `resourceId`: Specific resource identifier
- `status`: Event status (success, failure, partial)
- `statusCode`: HTTP status code or equivalent

### Context Fields
- `sourceIp`: Source IP address
- `userAgent`: User agent string
- `requestId`: Request identifier for tracing
- `serviceName`: Service generating the log
- `apiEndpoint`: API endpoint accessed
- `partner`: Partner/tenant identifier (if applicable)

## Standardized Audit Log Event Format

### Proto Schema Structure
```
syntax = "proto3";

package ua.vladyslav.shevchenko.audit.v1;

import "google/protobuf/timestamp.proto";

// Evolution rules:
// 1. Never reuse field numbers. Reserve numbers when removing fields.
// 2. Backward-compatible additions (optional/recommended fields, new enum values) = MINOR bump.
// 3. Breaking changes (removal, type change, required→optional) = MAJOR bump.
// 4. Documentation/build-only changes without contract impact = PATCH bump.
// 5. Payload uses a flat map of key/value pairs (string → string). Keep payload under ~32KB
//    and prefer namespaced keys (s3.object_size, staffsso.role, ...).
// Field comments note whether attributes are required, recommended, or optional to simplify reviews.

message AuditEvent {
  // Required: RFC3339 timestamp when the event was produced.
  google.protobuf.Timestamp timestamp = 1;

  // Required: globally unique event identifier (UUID v4 recommended).
  string event_id = 2;

  // Required: schema version applied to the payload, e.g. "1.0.0".
  string version = 3;

  // Required: actor that triggered the action.
  Identity identity = 4;

  // Required: business action description.
  Event event = 5;

  // Required: runtime/request context (service, tracing, request IDs).
  Context context = 6;

  // Optional: processing metadata for ingestion/ETL.
  optional Metadata metadata = 7;

  // Optional: service-specific payload as JSON string.
  optional string payload = 8;
}

message Identity {
  // Required: user/system identifier (UUID, login, etc.).
  string user_id = 1;

  // Optional: actor email when available.
  optional string user_email = 2;

  // Required: actor category (USER, SERVICE, SYSTEM).
  ActorType actor_type = 3;

  // Optional: active session or token identifier.
  optional string session_id = 4;
}

message Event {
  // Required: action in domain.verb format ("file.upload").
  string action = 1;

  // Required: resource/aggregate affected ("s3-object", "staff-account").
  string resource = 2;

  // Recommended: concrete identifier of the resource.
  string resource_id = 3;

  // Required: outcome of the action (SUCCESS/FAILURE).
  Status status = 4;

  // Optional: numeric status code (HTTP/gRPC/business code).
  optional int32 status_code = 5;
}

message Context {
  // Required: correlation identifier for cross-service tracing.
  string correlation_id = 1;

  // Required: producing service name ("s3-proxy", ...).
  string service_name = 2;

  // Optional: client IP address.
  optional string source_ip = 3;

  // Optional: HTTP/gRPC user agent string.
  optional string user_agent = 4;

  // Optional: request identifier supplied by the caller.
  optional string request_id = 5;

  // Optional: invoked API endpoint/method.
  optional string api_endpoint = 6;

  // Optional: partner / white-label label / brand.
  optional string partner = 7;

  // Optional: tenant or business unit identifier.
  optional string tenant = 8;
}

message Metadata {
  // Optional: checksum of the payload or referenced resource.
  optional string checksum = 1;

  // Optional: processing time in milliseconds.
  optional int64 processing_time = 2;
}

enum Status {
  STATUS_UNSPECIFIED = 0;
  STATUS_SUCCESS = 1;
  STATUS_FAILURE = 2;
}

enum ActorType {
  ACTOR_TYPE_UNSPECIFIED = 0;
  ACTOR_TYPE_USER = 1;
  ACTOR_TYPE_SERVICE = 2;
  ACTOR_TYPE_SYSTEM = 3;
}
```

## Options Considered

### Option 1: Loki + Alloy (Leverage Existing Infrastructure)

**Architecture:**
- Grafana Alloy for log collection and ingestion
- Loki for log storage and indexing
- Grafana for querying and visualization
- Wrapper API for programmatic access

**Pros:**
- Leverages existing company infrastructure
- Operational expertise already exists
- Cost-effective (no new licensing)
- Proven at scale for BO History project
- Native integration with Grafana ecosystem
- LogQL provides powerful querying capabilities
- Horizontal scaling capabilities
- **Already existing infrastructure**

**Cons:**
- Limited structured data querying compared to databases
- Less optimal for complex analytical queries
- Potential performance limitations for high-frequency queries
- Limited ACID compliance for critical audit requirements
- Difficult to control the event structure 
- Difficult to guarantee exactly once processing

**Implementation Approach:**
- Services send structured JSON logs to Alloy agents via stdout/stderr (use async appender)
- Alloy forwards logs to Loki with appropriate labels and parsing
- Wrapper API uses LogQL for queries and filters 
- Integration with existing Grafana dashboards

**Detailed Integration Architecture:**

```
┌─────────────┐    stdout/stderr    ┌─────────────┐    HTTP/gRPC    ┌─────────────┐
│   Service   │ ──────────────────► │ Alloy Agent │ ──────────────► │    Loki     │
│ (s3-proxy)  │   structured JSON   │   (local)   │   batched logs  │  (cluster)  │
└─────────────┘                     └─────────────┘                 └─────────────┘
                                           │                               │
                                           ▼                               ▼
                                    ┌─────────────┐                 ┌─────────────┐
                                    │Local Buffer │                 │   Grafana   │
                                    │& Retry Queue│                 │  (queries)  │
                                    └─────────────┘                 └─────────────┘
```

**Possible Log Collection Methods:**
1. **stdout/stderr capture** - Alloy scrapes container logs
2. **File-based logging** - Services write to files, Alloy tails them
3. **Direct HTTP** - Services send directly to Alloy HTTP endpoint (backup method)

### Option 2: Kafka + ClickHouse (Dedicated Audit System)

**Architecture:**
- Apache Kafka for event streaming and buffering
- ClickHouse for columnar storage and analytics
- Custom wrapper API for queries
- Kafka Connect for data pipeline

**Pros:**
- Excellent performance for analytical queries
- Native columnar storage optimized for time-series data
- High compression ratios
- SQL-compatible query interface
- Horizontal scaling
- Strong consistency guarantees
- Strong event structure control via kafka (registry)
- Easy to guarantee exactly once processing via kafka

**Cons:**
- Introduces new infrastructure components
- Additional operational overhead
- Learning curve for team
- Higher infrastructure costs
- Complex cluster management

**Implementation Approach:**
- Services publish audit events to Kafka topics using reliable producers
- Kafka Connect JDBC sink streams data to ClickHouse with exactly-once semantics
- ClickHouse materialized views for optimized queries and real-time analytics
- REST API layer for external access with caching and query optimization

**Detailed Integration Architecture:**

```
┌─────────────┐    HTTP/Binary    ┌─────────────┐    Streaming    ┌─────────────────┐
│   Service   │ ─────────────────► │    Kafka    │ ──────────────► │ Kafka Connect   │
│ (s3-proxy)  │   audit events    │  (cluster)  │   batch write   │ ClickHouse Sink │
└─────────────┘                   └─────────────┘                 └─────────────────┘
                                         │                               │
                                         ▼                               ▼
                                  ┌─────────────┐                 ┌─────────────────┐
                                  │ Topic Part. │                 │   ClickHouse    │
                                  │& Retention  │                 │    Cluster      │
                                  └─────────────┘                 └─────────────────┐
                                                                           │
                                                                           ▼
                                                                    ┌─────────────────┐
                                                                    │ Wrapper API +   │
                                                                    │Analytics Engine │
                                                                    └─────────────────┘
```

### Option 3: Kafka + PostgreSQL/TimescaleDB (ACID Compliance) ***(SELECTED)***

**Architecture:**
- Apache Kafka for event streaming and buffering
- PostgreSQL with TimescaleDB extension for time-series storage
- Kafka Connect for data pipeline with JDBC sink
- Connection pooling and read replicas for query performance
- Standard SQL interface with full ACID guarantees

**Pros:**
- Full ACID compliance for audit integrity
- Familiar PostgreSQL ecosystem
- Strong consistency guarantees
- Mature tooling and monitoring
- SQL standard compliance
- Time-series optimizations with TimescaleDB
- Excellent support for complex queries and joins
- Built-in backup and recovery mechanisms
- Strong event structure control via kafka (registry)
- Easy to guarantee exactly once processing via kafka

**Cons:**
- Higher storage costs compared to columnar stores
- Complex partitioning strategy required
- Additional operational overhead for Kafka cluster

**Implementation Approach:**
- Services publish audit events to Kafka topics using idempotent producers with ACID guarantees
- Kafka Connect JDBC sink streams data to PostgreSQL/TimescaleDB with exactly-once semantics
- TimescaleDB hypertables for time-series partitioning and compression policies
- PostgreSQL continuous aggregates for pre-computed analytics and reporting
- REST API layer with connection pooling, read replicas, and query optimization
- Standard SQL interface for complex analytical queries and joins

**Detailed Integration Architecture:**

```
┌─────────────┐    HTTP/Binary    ┌─────────────┐    Streaming    ┌─────────────────┐
│   Service   │ ─────────────────► │    Kafka    │ ──────────────► │ Kafka Connect   │
│ (s3-proxy)  │   audit events    │  (cluster)  │   batch write   │ JDBC Sink       │
└─────────────┘                   └─────────────┘                 └─────────────────┘
                                         │                               │
                                         ▼                               ▼
                                  ┌─────────────┐                 ┌─────────────────┐
                                  │ Topic Part. │                 │  PostgreSQL +   │
                                  │& Retention  │                 │   TimescaleDB   │
                                  └─────────────┘                 └─────────────────┐
                                                                           │
                                                                           ▼
                                                                    ┌─────────────────┐
                                                                    │ Wrapper API +   │
                                                                    │  Query Engine   │
                                                                    └─────────────────┘
```

**Component Architecture Diagram:**

<img width="965" height="637" alt="image" src="https://github.com/user-attachments/assets/4e936167-52fc-40b7-bd65-9690e2fd55d0" />


## Options Comparison / Cost Analysis

### **Monthly Infrastructure Costs (AWS Example)**

#### **Option 1: Loki + Alloy Cluster**
```
Year 1-2 (Small cluster):
- 3x Loki nodes (r6i.2xlarge): $1,800/month
- Object storage (S3): $200/month
- Alloy agents: $100/month
Total: ~$2,100/month

Year 3-7 (Scaled cluster):
- 8x Loki nodes (r6i.4xlarge): $8,000/month  
- Object storage (S3): $800/month
- Load balancers: $200/month
Total: ~$9,000/month
```

#### **Option 2: Kafka + ClickHouse**
```
Year 1-2 (Initial setup):
- 3x Kafka brokers with KRaft (r6i.2xlarge): $1,800/month
- 3x ClickHouse nodes (r6i.4xlarge): $3,000/month
- Storage and networking: $300/month
Total: ~$5,100/month

Year 3-7 (Production scale):
- 6x Kafka brokers with KRaft (r6i.4xlarge): $6,000/month
- 12x ClickHouse nodes (r6i.8xlarge): $24,000/month
- Storage and networking: $2,000/month
Total: ~$32,000/month
```

#### **Option 3: Kafka + PostgreSQL/TimescaleDB**
```
Year 1-2 (Single node):
- 3x Kafka brokers with KRaft (r6i.2xlarge): $1,800/month
- 1x TimescaleDB (r6i.4xlarge + 5TB): $1,500/month
- Backup storage: $200/month
Total: ~$3,500/month

Year 3-7 (Multi-node cluster):
- 6x Kafka brokers with KRaft (r6i.4xlarge): $6,000/month
- 10x TimescaleDB data nodes: $15,000/month
- 2x Access nodes: $2,000/month
- Storage (EBS gp3): $5,000/month
Total: ~$28,000/month
```

### **Options Comparison Matrix (Updated for Existing Infrastructure)**

| **Criteria**                      | **Option 1: Loki + Alloy** | **Option 2: Kafka + ClickHouse** | **Option 3: Kafka + PostgreSQL/TimescaleDB** |
|-----------------------------------|---------------------------|----------------------------------|---------------------------------------------|
| **Data Capacity**                 | 100TB-1PB | 1-10PB                           | 10PB+ (distributed) |
| **7-Year Cost (approximate calculations)** | $55-100K | $80-130K                         | **$45-85K** ✅ |
| **ACID Compliance**               | Limited | Limited                          | **Full ACID** ✅ |
| **Query Performance**             | Good (LogQL) | **Excellent** (SQL) ✅           | **Excellent** (SQL) ✅ |
| **Operational Overhead**          | **Low** (existing infra) | **High** (learning curve)        | **Low** (existing expertise) ✅ |
| **Horizontal Scaling**            | Good | **Excellent** ✅                  | **Excellent** ✅ |
| **Data Integrity**                | Eventually consistent | Strong consistency               | **ACID + transactions** ✅ |
| **Team Expertise**                | **Low** (learning curve) | **Low** (learning curve)         | **High** (PostgreSQL) ✅ |
| **Implementation Risk**           | **Low** | **High**                         | **Low** ✅ |
| **Compliance Ready**              | Partial | Partial                          | **Full** ✅ |

### **Key Insights**

1. **Option 3**: **BEST CHOICE** - Lowest cost, highest compliance, leverages team expertise
2. **Option 1**: Good fallback if simplicity is prioritized over advanced analytics
3. **Option 2**: Future consideration when team gains ClickHouse expertise

### **Cost Optimization Strategies:**

#### **Option 1 Optimization:**
- Use S3 Intelligent Tiering for 40% storage savings
- Implement retention policies to reduce long-term costs
- Leverage existing Grafana infrastructure

#### **Option 2 Optimization:**
- Use ClickHouse compression (90% savings on historical data)
- Implement tiered storage for older data
- Consider managed ClickHouse services

#### **Option 3 Optimization:**
- Use TimescaleDB compression policies (70% savings)
- Implement read replicas for query scaling
- Consider Aurora PostgreSQL for managed service

### **PostgreSQL/TimescaleDB Licensing Details**

#### **PostgreSQL: 100% Free**
- **License**: PostgreSQL License (similar to BSD/MIT)
- **Cost**: \$0 forever
- **Features**: Full database with ACID compliance, JSON support, extensions
- **Limitations**: None - enterprise-grade features included

#### **TimescaleDB Licensing Options**

| **Edition** | **Cost** | **Features** | **Best For** |
|-------------|----------|--------------|--------------|
| **TimescaleDB Open Source** | **$0** | Basic time-series features, compression, continuous aggregates | **Recommended for audit logging** |
| **TimescaleDB Cloud** | $0.50-2.00/hour | Managed service, automated backups, high availability | Small to medium deployments |
| **TimescaleDB Enterprise** | $5K-30K/year | Advanced security, multi-node clustering, enterprise support | Large enterprise deployments |

#### **For Our Audit Use Case:**
- **TimescaleDB Open Source (FREE)** provides all needed features:
  - Hypertables for time-series partitioning
  - Compression policies (70% storage savings)  
  - Continuous aggregates for reporting
  - All PostgreSQL ACID compliance features

**Updated 7-Year Cost**: \$220-400K instead of \$250-430K (saving $30K in licensing)

## Recommendation for Our Use Case

For 7-year audit retention with 10K events/sec:

1. Start: Single node (5TB capacity)
2. Scale to: 3-node cluster within 2 years
3. Final: 10-20 node cluster for full 7-year retention
4. Total capacity: 2-3 PB compressed storage

This provides excellent data integrity, ACID compliance, and SQL analytical capabilities for long-term audit requirements.

**Choose Option 3 (Kafka + PostgreSQL/TimescaleDB)** - Best fit for our specific situation:

### **Why Option 3 is Optimal:**
✅ **Team Expertise**: Strong PostgreSQL experience, no ClickHouse learning curve  
✅ **Performance + Analytics**: TimescaleDB provides excellent analytical capabilities  
✅ **Existing Infrastructure**: Leverages existing Kafka and PostgreSQL deployment  
✅ **ACID Compliance**: Full transactional guarantees for audit integrity  
✅ **Reduced Risk**: Minimal operational overhead with familiar technology stack

### **Implementation Strategy:**
1. **Week 1-2**: TimescaleDB extension setup + Kafka + Kafka Schema Registry + Kafka Connect JDBC sink
2. **Week 3**: Create common library for publishing event to the kafka (considering different architecture solution eventType per topic, one topic with many partitions etc. )
3. **Week 4**: Service integration  
4. **Week 5-6**: Create audit-service (queries, reporting), Wrapper API, monitoring, and analytical queries

**Choose Option 2 (Kafka + ClickHouse)** - when a team have more time and opportunity for training and experiments. 
Best balance of cost, performance, and analytics capabilities with existing infrastructure.

**Fallback**: Option 1 (Loki) if simplicity is prioritized over analytics capabilities.
