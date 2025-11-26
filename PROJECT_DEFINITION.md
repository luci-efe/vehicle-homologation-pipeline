# Vehicle Homologation Pipeline - Formal Project Definition

## Executive Summary

This document defines the **Vehicle Homologation Pipeline**, a dual-course college project integrating **DevOps** and **Big Data** disciplines. The system ingests vehicle catalog data from multiple insurance companies, normalizes records, applies machine learning for vehicle matching, and provides a unified master catalog accessible via a web application.

**Courses**: DevOps + Big Data Processing
**Institution**: ITESO - Departamento de Electrónica, Sistemas e Informática
**Semester**: Autumn 2025

---

## Table of Contents

1. [Project Objectives](#1-project-objectives)
2. [Business Problem](#2-business-problem)
3. [Data Overview](#3-data-overview)
4. [Architecture](#4-architecture)
5. [Big Data Deliverables](#5-big-data-deliverables)
6. [DevOps Deliverables](#6-devops-deliverables)
7. [Tech Stack](#7-tech-stack)
8. [Infrastructure](#8-infrastructure)
9. [CI/CD Strategy](#9-cicd-strategy)
10. [Project Structure](#10-project-structure)
11. [Development Workflow](#11-development-workflow)
12. [Grading Criteria Alignment](#12-grading-criteria-alignment)

---

## 1. Project Objectives

### Primary Goals
1. **Data Integration**: Ingest and normalize vehicle catalogs from 3 insurance companies (HDI, Qualitas, Zurich)
2. **Machine Learning**: Build a classification model to match new vehicles to existing master records
3. **Real-Time Processing**: Implement streaming data pipeline using Kafka
4. **Web Application**: Provide a vehicle catalog viewer with search and browse capabilities
5. **Infrastructure as Code**: Provision all Azure resources using Terraform
6. **CI/CD Excellence**: Implement complete pipelines with testing and multi-environment deployment

### Success Metrics
- Master catalog accuracy ≥ 90% (vehicle matching)
- API response time < 500ms for catalog queries
- 100% infrastructure managed via Terraform
- Automated deployments to Dev and Prod environments
- Code coverage ≥ 80% for backend

---

## 2. Business Problem

### Context
Insurance companies maintain independent vehicle catalogs with:
- Inconsistent brand naming (e.g., "MERCEDES-BENZ" vs "MERCEDES BENZ")
- Different model representations
- Varied version/trim descriptions
- Unique internal identifiers

### Solution
Create a **homologated** (unified) master catalog that:
1. Normalizes all vehicle attributes to a standard format
2. Generates deterministic hashes for vehicle matching
3. Uses ML to classify new entries as matches or new insertions
4. Tracks which insurers carry each vehicle
5. Provides API access for catalog queries

---

## 3. Data Overview

### Source Data
| Insurer | File | Records | Status |
|---------|------|---------|--------|
| HDI | `hdi-origin.csv` | ~38,000 | Active |
| Qualitas | `qualitas-origin.csv` | ~40,000 | Active |
| Zurich | `zurich-origin.csv` | ~39,000 | Active |
| **Total** | | **~117,000** | |

### Schema
All CSV files share the same structure:

| Column | Type | Description | Example |
|--------|------|-------------|---------|
| `origen_aseguradora` | String | Insurer identifier | HDI, QUALITAS, ZURICH |
| `id_original` | String | Insurer's internal ID | 9146, 372340 |
| `marca` | String | Vehicle brand | ACURA, TOYOTA, BMW |
| `modelo` | String | Model name | MDX, COROLLA, SERIE 3 |
| `anio` | Integer | Model year | 2020, 2023, 2025 |
| `version_original` | String | Trim/spec (free text) | "PREMIUM, L4, 2.0L, 150 CP, 4 PUERTAS, AUT" |
| `transmision` | String | Transmission type | AUTO, MANUAL, (empty) |
| `activo` | String/Int | Active flag | 1, TRUE |

### Normalization Rules
1. **Brand**: Uppercase, remove accents, apply alias mapping
2. **Model**: Uppercase, remove accents, collapse multiple spaces
3. **Transmission**: Normalize to AUTO or MANUAL (infer from version if empty)
4. **commercial_hash**: `SHA-256(brand_norm|model_norm|year|transmission_norm)`

---

## 4. Architecture

### High-Level Architecture

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                              DATA SOURCES                                    │
├─────────────────────────────────────────────────────────────────────────────┤
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐                       │
│  │  HDI CSV     │  │ Qualitas CSV │  │  Zurich CSV  │                       │
│  └──────┬───────┘  └──────┬───────┘  └──────┬───────┘                       │
│         │                 │                 │                                │
│         └─────────────────┼─────────────────┘                                │
│                           ▼                                                  │
├─────────────────────────────────────────────────────────────────────────────┤
│                         BATCH PROCESSING                                     │
│  ┌─────────────────────────────────────────────────────────────────────┐    │
│  │  Apache Spark (PySpark)                                              │    │
│  │  • Schema validation                                                 │    │
│  │  • Data cleaning & normalization                                     │    │
│  │  • commercial_hash generation                                        │    │
│  │  • Master catalog creation                                           │    │
│  └─────────────────────────────────────────────────────────────────────┘    │
│                           │                                                  │
│                           ▼                                                  │
├─────────────────────────────────────────────────────────────────────────────┤
│                       MACHINE LEARNING                                       │
│  ┌─────────────────────────────────────────────────────────────────────┐    │
│  │  Spark MLlib - Random Forest Classifier                              │    │
│  │  • Feature engineering (StringIndexer, VectorAssembler)              │    │
│  │  • Train/Test split (80/20)                                          │    │
│  │  • Model evaluation (Accuracy, F1, Precision, Recall)                │    │
│  │  • Model persistence                                                 │    │
│  └─────────────────────────────────────────────────────────────────────┘    │
│                           │                                                  │
│                           ▼                                                  │
├─────────────────────────────────────────────────────────────────────────────┤
│                      STREAMING PIPELINE                                      │
│  ┌────────────────┐     ┌────────────────┐     ┌────────────────┐          │
│  │ Kafka Producer │ ──▶ │  Kafka Broker  │ ──▶ │ Spark Consumer │          │
│  │ (Python)       │     │                │     │ (Structured    │          │
│  │                │     │                │     │  Streaming)    │          │
│  └────────────────┘     └────────────────┘     └────────┬───────┘          │
│                                                          │                   │
│                                                          ▼                   │
│                                               ┌──────────────────┐          │
│                                               │  Parquet Files   │          │
│                                               │  (Partitioned)   │          │
│                                               └────────┬─────────┘          │
│                                                        │                     │
│                                                        ▼                     │
│                                               ┌──────────────────┐          │
│                                               │    Power BI      │          │
│                                               │   Dashboard      │          │
│                                               └──────────────────┘          │
├─────────────────────────────────────────────────────────────────────────────┤
│                        DATA STORAGE                                          │
│  ┌──────────────────────────────┐     ┌──────────────────────────────┐     │
│  │  PostgreSQL (Local/Azure)    │     │  Azure Blob Storage          │     │
│  │  • Master catalog            │     │  • Raw data (CSVs)           │     │
│  │  • Vehicle metadata          │     │  • Processed data            │     │
│  │  • Insurer mappings          │     │  • ML models                 │     │
│  └──────────────────────────────┘     └──────────────────────────────┘     │
│                           │                                                  │
│                           ▼                                                  │
├─────────────────────────────────────────────────────────────────────────────┤
│                       WEB APPLICATION                                        │
│  ┌──────────────────────────────┐     ┌──────────────────────────────┐     │
│  │  FastAPI Backend             │     │  React Frontend              │     │
│  │  • REST API                  │ ◀─▶ │  • Vehicle catalog viewer    │     │
│  │  • PostgreSQL connection     │     │  • Search & filter           │     │
│  │  • OpenAPI documentation     │     │  • Insurer availability      │     │
│  └──────────────────────────────┘     └──────────────────────────────┘     │
└─────────────────────────────────────────────────────────────────────────────┘
```

### Infrastructure Architecture

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                            AZURE CLOUD                                       │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                              │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │  Resource Group: rg-vehicle-homologation-{env}                       │   │
│  │                                                                      │   │
│  │  ┌─────────────────┐  ┌─────────────────┐  ┌─────────────────┐     │   │
│  │  │ App Service     │  │ App Service     │  │ PostgreSQL      │     │   │
│  │  │ (Backend API)   │  │ (Frontend Web)  │  │ Flexible Server │     │   │
│  │  │ Python 3.11     │  │ Node 18 LTS     │  │ v15             │     │   │
│  │  └─────────────────┘  └─────────────────┘  └─────────────────┘     │   │
│  │                                                                      │   │
│  │  ┌─────────────────┐  ┌─────────────────┐  ┌─────────────────┐     │   │
│  │  │ Storage Account │  │ Container       │  │ Application     │     │   │
│  │  │ (Blob Storage)  │  │ Registry        │  │ Insights        │     │   │
│  │  │ raw/processed/ml│  │ Docker images   │  │ APM/Metrics     │     │   │
│  │  └─────────────────┘  └─────────────────┘  └─────────────────┘     │   │
│  │                                                                      │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                              │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │  Azure Databricks (Production Spark - pay per use)                   │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                              │
└─────────────────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────────────────┐
│                         LOCAL DEVELOPMENT                                    │
├─────────────────────────────────────────────────────────────────────────────┤
│  Docker Compose:                                                             │
│  • Spark Master + Workers                                                    │
│  • Kafka + Zookeeper                                                         │
│  • PostgreSQL                                                                │
│  • Jupyter Notebook Server                                                   │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## 5. Big Data Deliverables

### 5.1 Batch Processing Notebook (Completed in Previous Delivery)
**Location**: `spark/notebooks/final_project/batch_processing/`

| Section | Points | Status |
|---------|--------|--------|
| Data ingestion from CSVs | - | ✅ Done |
| Schema definition with SparkUtils | - | ✅ Done |
| Data cleaning and filtering | - | ✅ Done |
| Brand/Model/Transmission normalization | - | ✅ Done |
| commercial_hash generation | - | ✅ Done |
| Master catalog creation | - | ✅ Done |
| PostgreSQL persistence | - | ✅ Done |

### 5.2 Machine Learning Notebook
**Location**: `spark/notebooks/final_project/ml/`

| Section | Points | Description |
|---------|--------|-------------|
| ML Algorithm Selection | 10 | Random Forest Classifier - binary classification |
| Dataset Description | 20 | ~117K records, balanced analysis, feature description |
| ML Training Process | 30 | Pipeline: StringIndexer → VectorAssembler → RandomForest |
| ML Evaluation | 20 | Accuracy, F1, Precision, Recall metrics |
| Presentation | 20 | Live demo of model loading and prediction |

**Classification Problem**:
- **Input**: New vehicle record (brand, model, year, transmission)
- **Output**: 0 = No match (INSERT), 1 = Match exists (UPDATE/LINK)
- **Algorithm**: Random Forest (handles categorical features, ensemble robustness)

### 5.3 Structured Streaming Notebook
**Location**: `spark/notebooks/final_project/streaming_processing/`

| Section | Points | Description |
|---------|--------|-------------|
| Producer | 30 | Python Kafka producer simulating vehicle feed |
| Consumer - Stream Creation | 10 | Spark Structured Streaming from Kafka topic |
| Transformations | 15 | Normalization, enrichment, aggregations |
| Persistence | 15 | Parquet files partitioned by date |
| Power BI Dashboard | 10 | Visual summary of processed vehicles |
| Presentation | 20 | Live demo of producer/consumer flow |

---

## 6. DevOps Deliverables

### 6.1 Azure DevOps Setup

| Component | Description | Status |
|-----------|-------------|--------|
| Backlog | User stories and tasks in Azure Boards | Pending |
| Wiki | Project documentation with diagrams | Pending |
| Repository | Connected GitHub repo | Pending |
| Pipelines | CI/CD for Backend, Frontend, Infrastructure | Defined |

### 6.2 Wiki Documentation Requirements

1. **Project Description** - Business problem and solution overview
2. **Component Diagram** - Class diagrams for backend/frontend
3. **Tech Stack** - Complete technology list with versions
4. **Infrastructure Diagram** - Azure resources and connections
5. **Deployment Diagram** - Environment topology (Dev/Prod)

### 6.3 CI/CD Pipelines

| Pipeline | Trigger | Stages |
|----------|---------|--------|
| Backend | `backend/**` changes | Build → Test → Deploy Dev → Deploy Prod |
| Frontend | `frontend/**` changes | Build → Test → Deploy Dev → Deploy Prod |
| Infrastructure | `infra/terraform/**` changes | Validate → Plan → Apply |

### 6.4 Presentation Checklist

| Item | Description |
|------|-------------|
| Project Description | Explain business problem and solution |
| Technology Description | Present tech stack and architecture |
| Branch Strategy | Demo feature → dev → main flow |
| Code Change | Make a small change in code |
| PR Authorization | Create and approve PR in Azure DevOps |
| Dev Pipeline | Run pipeline and show deployment to Dev |
| Unit Tests | Show test results in pipeline |
| Dev Environment | Access app in Dev URL |
| Prod Approval | Approve deployment to Production |
| Prod Environment | Show change live in Production |
| APM | Show traces, errors, messages in App Insights |
| Azure Metrics | Display CPU, Memory, Request metrics |

---

## 7. Tech Stack

### Big Data Layer
| Technology | Version | Purpose |
|------------|---------|---------|
| Apache Spark | 3.5.x | Distributed processing |
| PySpark | 3.5.x | Python API for Spark |
| Spark MLlib | 3.5.x | Machine learning |
| Kafka | 3.x | Message streaming |
| Jupyter | Latest | Notebook interface |

### Backend
| Technology | Version | Purpose |
|------------|---------|---------|
| Python | 3.11+ | Runtime |
| FastAPI | 0.100+ | REST framework |
| SQLAlchemy | 2.0+ | ORM |
| Pydantic | 2.0+ | Validation |
| Uvicorn | 0.23+ | ASGI server |
| pytest | 7.0+ | Testing |

### Frontend
| Technology | Version | Purpose |
|------------|---------|---------|
| React | 18+ | UI library |
| TypeScript | 5.0+ | Type safety |
| Vite | 5.0+ | Build tool |
| TailwindCSS | 3.0+ | Styling |
| React Query | 5.0+ | Data fetching |

### Infrastructure
| Technology | Version | Purpose |
|------------|---------|---------|
| Terraform | 1.5+ | IaC |
| Docker | 24+ | Containerization |
| Azure DevOps | - | CI/CD |
| Azure App Service | - | Web hosting |
| Azure PostgreSQL | 15 | Database |
| Azure Blob Storage | - | Data lake |

---

## 8. Infrastructure

### Azure Resources (via Terraform)

| Resource | Name Pattern | Tier |
|----------|--------------|------|
| Resource Group | `rg-vehicle-homologation-{env}` | - |
| App Service Plan | `asp-vehicle-homologation-{env}` | F1 (Dev) / B1 (Prod) |
| Backend App | `app-vehicle-homologation-{env}-api` | Linux/Python 3.11 |
| Frontend App | `app-vehicle-homologation-{env}-web` | Linux/Node 18 |
| PostgreSQL | `psql-vehicle-homologation-{env}` | B_Standard_B1ms |
| Storage Account | `stvehiclehomologation{env}` | Standard LRS |
| Container Registry | `acrvehiclehomologation{env}` | Basic |
| App Insights | `appi-vehicle-homologation-{env}` | - |

### Terraform Files

```
infra/terraform/
├── main.tf           # All resource definitions
├── dev.tfvars        # Development variables
├── prod.tfvars       # Production variables
└── modules/          # (Future) Modularized resources
```

---

## 9. CI/CD Strategy

### Branch Strategy

```
main (production)
 │
 ├── dev (integration)
 │    │
 │    ├── feature/batch-processing
 │    ├── feature/ml-pipeline
 │    ├── feature/streaming
 │    ├── feature/backend-api
 │    ├── feature/frontend-catalog
 │    └── infra/azure-resources
 │
 └── hotfix/* (emergency fixes to main)
```

### Pipeline Flow

```
┌──────────────┐     ┌──────────────┐     ┌──────────────┐
│   Feature    │────▶│     Dev      │────▶│    Main      │
│   Branch     │ PR  │    Branch    │ PR  │   Branch     │
└──────────────┘     └──────────────┘     └──────────────┘
                            │                     │
                            ▼                     ▼
                     ┌──────────────┐     ┌──────────────┐
                     │ Deploy Dev   │     │ Deploy Prod  │
                     │ Environment  │     │ Environment  │
                     └──────────────┘     └──────────────┘
```

### Quality Gates

1. **PR to Dev**:
   - CodeRabbit AI review
   - Unit tests pass
   - Lint checks pass

2. **Deploy to Dev**:
   - Automatic on merge to dev
   - Integration tests

3. **Deploy to Prod**:
   - Manual approval required
   - Production environment gate

---

## 10. Project Structure

```
vehicle-homologation-pipeline/
├── .azure-pipelines/          # CI/CD pipeline definitions
│   ├── backend-pipeline.yml
│   ├── frontend-pipeline.yml
│   └── infrastructure-pipeline.yml
├── .claude/                   # Claude Code configuration
├── .github/                   # GitHub configuration (optional)
├── backend/                   # FastAPI application
│   ├── app/
│   │   ├── __init__.py
│   │   ├── main.py
│   │   ├── models/
│   │   ├── routers/
│   │   ├── services/
│   │   └── database.py
│   ├── tests/
│   ├── requirements.txt
│   └── Dockerfile
├── frontend/                  # React application
│   ├── src/
│   │   ├── components/
│   │   ├── pages/
│   │   ├── services/
│   │   └── App.tsx
│   ├── package.json
│   └── Dockerfile
├── spark/                     # Spark notebooks and modules
│   ├── notebooks/
│   │   └── final_project/
│   │       ├── batch_processing/
│   │       ├── ml/
│   │       └── streaming_processing/
│   └── src/
│       └── utils/
├── infra/                     # Infrastructure as Code
│   └── terraform/
│       ├── main.tf
│       ├── dev.tfvars
│       └── prod.tfvars
├── data/                      # Data files
│   ├── raw/                   # Original CSVs
│   ├── processed/             # Normalized data
│   └── ml/                    # ML datasets
├── docker/                    # Docker configurations
├── openspec/                  # OpenSpec documentation
│   ├── project.md
│   ├── AGENTS.md
│   ├── specs/
│   └── changes/
├── planning-context/          # Project planning materials
│   ├── bigdata-examples/
│   ├── devops-proposal-inspo/
│   └── project-instructions/
├── docker-compose.yml         # Local development environment
├── AGENTS.md                  # AI assistant instructions
├── CLAUDE.md                  # Claude Code configuration
├── PROJECT_DEFINITION.md      # This document
└── README.md                  # Quick start guide
```

---

## 11. Development Workflow

### Local Development Setup

```bash
# 1. Clone repository
git clone <repo-url>
cd vehicle-homologation-pipeline

# 2. Start local services (Spark, Kafka, PostgreSQL)
docker-compose up -d

# 3. Backend development
cd backend
python -m venv venv
source venv/bin/activate
pip install -r requirements.txt
uvicorn app.main:app --reload

# 4. Frontend development
cd frontend
npm install
npm run dev

# 5. Spark notebooks
cd spark
jupyter notebook
```

### OpenSpec Workflow

1. **For new features**: Run `/openspec:proposal` to create a change proposal
2. **For implementation**: Run `/openspec:apply` to implement approved changes
3. **After deployment**: Run `/openspec:archive` to archive completed changes

---

## 12. Grading Criteria Alignment

### Big Data - Machine Learning (100 points)

| Criteria | Points | How We Address |
|----------|--------|----------------|
| ML Algorithm Selection | 10 | Random Forest with justification |
| Dataset Description | 20 | Full schema, balance analysis, feature descriptions |
| ML Training | 30 | Complete pipeline with hyperparameter justification |
| ML Evaluation | 20 | Multiple metrics with interpretation |
| Presentation | 20 | Live model demo with Q&A preparation |

### Big Data - Structured Streaming (100 points)

| Criteria | Points | How We Address |
|----------|--------|----------------|
| Kafka Producer | 30 | Python producer simulating vehicle feed |
| Stream Creation | 10 | Spark Structured Streaming consumer |
| Transformations | 15 | Normalization, aggregations |
| Persistence | 15 | Partitioned Parquet files |
| Power BI Dashboard | 10 | Vehicle processing visualization |
| Presentation | 20 | Live producer/consumer demo |

### DevOps (Presentation-based)

| Criteria | How We Address |
|----------|----------------|
| Project Description | Wiki documentation |
| Technology Description | Architecture diagrams |
| Branch Strategy | feature → dev → main flow |
| Code Change + PR | Live demo during presentation |
| Dev Pipeline | Automated on dev merge |
| Unit Tests | pytest with coverage |
| Dev Deployment | Azure App Service Dev |
| Prod Approval | Environment gate |
| Prod Deployment | Azure App Service Prod |
| APM | Application Insights |
| Azure Metrics | Portal dashboards |

---

## Appendix A: ML Algorithm Recommendation

### Why Random Forest for Vehicle Matching?

1. **Handles Categorical Features**: Brand, model, and transmission are categorical - Random Forest handles these via StringIndexer without manual encoding
2. **Ensemble Robustness**: Multiple decision trees reduce overfitting
3. **Feature Importance**: Provides insights into which features drive matching
4. **Moderate Dataset Size**: ~117K records is well within Random Forest's sweet spot
5. **No Feature Scaling Required**: Unlike SVM or Logistic Regression
6. **Interpretable**: Can explain predictions via tree structure

### Alternative Considered

| Algorithm | Pros | Cons | Decision |
|-----------|------|------|----------|
| Logistic Regression | Simple, fast | Assumes linear relationships | Rejected |
| Decision Tree | Interpretable | Prone to overfitting | Rejected |
| SVM | Good for high-dimensional | Requires feature scaling, slow | Rejected |
| **Random Forest** | Robust, handles categorical | Slightly slower training | **Selected** |

---

## Appendix B: Streaming Architecture

### Kafka Topics

| Topic | Purpose | Partitions |
|-------|---------|------------|
| `vehicle-catalog-hdi` | HDI vehicle updates | 3 |
| `vehicle-catalog-qualitas` | Qualitas vehicle updates | 3 |
| `vehicle-catalog-zurich` | Zurich vehicle updates | 3 |

### Message Format

```json
{
  "origen_aseguradora": "HDI",
  "id_original": "12345",
  "marca": "TOYOTA",
  "modelo": "COROLLA",
  "anio": 2023,
  "version_original": "LE, L4, 2.0L, 150 HP, 4 PUERTAS, AUT",
  "transmision": "AUTO",
  "activo": 1,
  "timestamp": "2025-11-26T10:30:00Z"
}
```

### Consumer Output

- **Format**: Parquet
- **Partitioning**: `year/month/day`
- **Location**: `/data/streaming_output/` or Azure Blob Storage

---

*Document Version: 1.0*
*Last Updated: 2025-11-26*
*Author: Generated with Claude Code*
