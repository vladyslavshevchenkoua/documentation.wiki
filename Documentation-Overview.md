## Welcome to the my documentation hub.

This repository contains a collection of high-level system designs, architecture diagrams, technical overviews, researches created as part of various solution-design and engineering initiatives that developed by me and used in some form in the different cases. Each page focuses on a specific system or component and provides a structured breakdown of concepts, design decisions, and architectural patterns.

## 🎯 Purpose of This Repository 

This documentation repository is intended to:

- Present structured examples of system design work  
- Demonstrate architectural thinking and documentation skills  
- Provide reusable diagrams and reference models  
- Serve as a portfolio of solution designs and technical artifacts  
---

## 📘 Available Documents

### 1. Casino System 

A conceptual overview of a modern casino management system.  
This document outlines key modules, platform components, integration layers, and major data flows that support operational and regulatory processes.

**Includes:**

1. High-level component diagram. 
    - Event-Driven Communication
    - Saga Pattern for Distributed Transactions
    - Transactional Outbox Pattern
    - Communication Patterns 
    - Scalability
    - Database Sharding Strategy 
    - Cache Strategy
    - Kafka Partitioning Strategy

👉 **[View the full document](https://github.com/vladyslavshevchenkoua/documentation/wiki/Casino-System-%E2%80%90-High-Level-Architecture-Diagram)** 


2. Complete Flow Documentation:
    - User Login & Game Launch Flow  
    - First Deposit & Bonus Activation Flow
    - Bet Flow - Phase 1 (Freeze Money) 
    - Bet Flow - Phase 2 (Bonus Money)
    - Cancel Round Flow - Handle Errors and Refunds
    - Bonus Payout Flow - Convert Bonus After Wager Completion 

👉 **[View the full document](https://github.com/vladyslavshevchenkoua/documentation/wiki/Casino-System-%E2%80%90-Low-Level-Diagram-%E2%80%90-Complete-Flow-Documentation)** 


### 2. Centralized Audit System

1. High-level component diagram. 
    - Event-Driven Communication
    - Outbox Pattern for at least once delivery guarantees 
    - Event Sourcing and CQRS
    - Sync/Async communication via HTTP and Spring WebFlux
    - PostgreSQL with TimescaleDB extension 

👉 **[View the full document](https://github.com/vladyslavshevchenkoua/documentation/wiki/Centralized-Audit-Logging-System)** 

2. System-Service Design (Coming soon...)