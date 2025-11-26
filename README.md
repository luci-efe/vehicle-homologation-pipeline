# Vehicle Homologation Pipeline

A comprehensive data engineering platform that unifies vehicle catalog data from multiple insurance companies through batch processing, machine learning classification, and real-time streaming. This dual-course college project integrates **DevOps** and **Big Data** disciplines.

**Institution**: ITESO - Departamento de Electrónica, Sistemas e Informática
**Semester**: Autumn 2025

---

## Table of Contents

- [Overview](#overview)
- [Architecture](#architecture)
- [Tech Stack](#tech-stack)
- [Project Structure](#project-structure)
- [Getting Started](#getting-started)
- [Development Workflow](#development-workflow)
- [Data Pipeline](#data-pipeline)
- [Deployment](#deployment)
- [Contributing](#contributing)
- [License](#license)

---

## Overview

### Problem Statement

Insurance companies maintain independent vehicle catalogs with:
- Inconsistent brand naming conventions (e.g., "MERCEDES-BENZ" vs "MERCEDES BENZ")
- Different model representations and formats
- Varied version/trim descriptions
- Unique internal identifiers

This fragmentation makes it difficult to match vehicles across insurers, leading to data quality issues and operational inefficiencies.

### Solution

The Vehicle Homologation Pipeline creates a **unified master catalog** that:

1. **Ingests** raw vehicle data from 3 insurers (HDI, Qualitas, Zurich) - ~117,000 total records
2. **Normalizes** core attributes (brand, model, year, transmission) using deterministic hashing
3. **Classifies** new entries using ML (Random Forest) to match against existing records
4. **Processes** real-time updates via Kafka streaming
5. **Exposes** the master catalog through a REST API and web application

### Success Metrics

| Metric | Target |
|--------|--------|
| Master catalog accuracy | ≥ 90% |
| API response time | < 500ms |
| Infrastructure as Code | 100% |
| Backend code coverage | ≥ 80% |

---

## Architecture

### High-Level System Architecture

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                              DATA SOURCES                                    │
├─────────────────────────────────────────────────────────────────────────────┤
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐                       │
│  │  HDI CSV     │  │ Qualitas CSV │  │  Zurich CSV  │                       │
│  │  (~38,000)   │  │  (~40,000)   │  │  (~39,000)   │                       │
│  └──────┬───────┘  └──────┬───────┘  └──────┬───────┘                       │
│         └─────────────────┼─────────────────┘                                │
│                           ▼                                                  │
├─────────────────────────────────────────────────────────────────────────────┤
│                         BATCH PROCESSING                                     │
│  ┌─────────────────────────────────────────────────────────────────────┐    │
│  │  Apache Spark (PySpark)                                              │    │
│  │  • Schema validation          • commercial_hash generation           │    │
│  │  • Data cleaning              • Master catalog creation              │    │
│  │  • Brand/Model normalization  • PostgreSQL persistence               │    │
│  └─────────────────────────────────────────────────────────────────────┘    │
│                           │                                                  │
│                           ▼                                                  │
├─────────────────────────────────────────────────────────────────────────────┤
│                       MACHINE LEARNING                                       │
│  ┌─────────────────────────────────────────────────────────────────────┐    │
│  │  Spark MLlib - Random Forest Classifier                              │    │
│  │  • StringIndexer → VectorAssembler → RandomForest                    │    │
│  │  • Binary classification: MATCH (update) vs NEW (insert)             │    │
│  │  • Metrics: Accuracy, F1, Precision, Recall                          │    │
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
│                                               └──────────────────┘          │
├─────────────────────────────────────────────────────────────────────────────┤
│                        DATA STORAGE                                          │
│  ┌────────────────────────────┐     ┌────────────────────────────┐         │
│  │  PostgreSQL                │     │  Azure Blob Storage        │         │
│  │  • Master catalog          │     │  • Raw data (CSVs)         │         │
│  │  • Vehicle metadata        │     │  • Processed data          │         │
│  │  • Insurer mappings        │     │  • ML models               │         │
│  └────────────────────────────┘     └────────────────────────────┘         │
│                           │                                                  │
│                           ▼                                                  │
├─────────────────────────────────────────────────────────────────────────────┤
│                       WEB APPLICATION                                        │
│  ┌────────────────────────────┐     ┌────────────────────────────┐         │
│  │  FastAPI Backend           │     │  React Frontend            │         │
│  │  • REST API                │ ◀─▶ │  • Vehicle catalog viewer  │         │
│  │  • OpenAPI documentation   │     │  • Search & filter         │         │
│  │  • PostgreSQL connection   │     │  • Insurer availability    │         │
│  └────────────────────────────┘     └────────────────────────────┘         │
└─────────────────────────────────────────────────────────────────────────────┘
```

### Infrastructure Architecture (Azure)

```
┌─────────────────────────────────────────────────────────────────────────────┐
│  Resource Group: rg-vehicle-homologation-{env}                              │
│                                                                              │
│  ┌─────────────────┐  ┌─────────────────┐  ┌─────────────────┐             │
│  │ App Service     │  │ App Service     │  │ PostgreSQL      │             │
│  │ (Backend API)   │  │ (Frontend Web)  │  │ Flexible Server │             │
│  │ Python 3.11     │  │ Node 18 LTS     │  │ v15             │             │
│  └─────────────────┘  └─────────────────┘  └─────────────────┘             │
│                                                                              │
│  ┌─────────────────┐  ┌─────────────────┐  ┌─────────────────┐             │
│  │ Storage Account │  │ Container       │  │ Application     │             │
│  │ (Blob Storage)  │  │ Registry        │  │ Insights        │             │
│  │ raw/processed   │  │ Docker images   │  │ APM/Metrics     │             │
│  └─────────────────┘  └─────────────────┘  └─────────────────┘             │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## Tech Stack

### Big Data Layer

| Technology | Version | Purpose |
|------------|---------|---------|
| Apache Spark | 3.5.x | Distributed batch and stream processing |
| PySpark | 3.5.x | Python API for Spark |
| Spark MLlib | 3.5.x | Machine learning pipeline |
| Apache Kafka | 3.x | Message streaming |
| Jupyter Notebook | Latest | Interactive development |

### Backend

| Technology | Version | Purpose |
|------------|---------|---------|
| Python | 3.11+ | Runtime |
| FastAPI | 0.100+ | REST framework |
| SQLAlchemy | 2.0+ | ORM |
| Pydantic | 2.0+ | Data validation |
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

### Infrastructure & DevOps

| Technology | Version | Purpose |
|------------|---------|---------|
| Terraform | 1.5+ | Infrastructure as Code |
| Docker | 24+ | Containerization |
| Azure DevOps | - | CI/CD pipelines |
| Azure App Service | - | Web hosting |
| Azure PostgreSQL | 15 | Production database |
| Azure Blob Storage | - | Data lake |

---

## Project Structure

```
vehicle-homologation-pipeline/
├── .azure-pipelines/           # CI/CD pipeline definitions
│   ├── backend-pipeline.yml
│   ├── frontend-pipeline.yml
│   └── infrastructure-pipeline.yml
├── .claude/                    # Claude Code configuration
├── .github/                    # GitHub configuration
├── backend/                    # FastAPI application
│   ├── app/
│   │   ├── main.py
│   │   ├── models/
│   │   ├── routers/
│   │   ├── services/
│   │   └── database.py
│   ├── tests/
│   ├── requirements.txt
│   └── Dockerfile
├── frontend/                   # React application
│   ├── src/
│   │   ├── components/
│   │   ├── pages/
│   │   ├── services/
│   │   └── App.tsx
│   ├── package.json
│   └── Dockerfile
├── spark/                      # Spark notebooks and modules
│   ├── notebooks/
│   │   └── final_project/
│   │       ├── batch_processing/
│   │       ├── ml/
│   │       └── streaming_processing/
│   └── src/
│       └── utils/
├── infra/                      # Infrastructure as Code
│   └── terraform/
│       ├── main.tf
│       ├── dev.tfvars
│       └── prod.tfvars
├── data/                       # Data files
│   ├── raw/                    # Original CSVs
│   ├── processed/              # Normalized data
│   └── ml/                     # ML datasets
├── docker/                     # Docker configurations
├── openspec/                   # OpenSpec documentation
├── planning-context/           # Project planning materials
├── docker-compose.yml          # Local development environment
├── AGENTS.md                   # AI assistant instructions
├── CLAUDE.md                   # Claude Code configuration
├── PROJECT_DEFINITION.md       # Detailed project definition
├── ROADMAP.md                  # Development roadmap
├── DEVELOPMENT_STEPS.md        # Step-by-step checklist
└── README.md                   # This file
```

---

## Getting Started

### Prerequisites

- **Docker Desktop** (with Docker Compose)
- **Python 3.11+** with venv
- **Node.js 18+** with npm
- **Git**

### Local Development Setup

#### 1. Clone the Repository

```bash
git clone <repo-url>
cd vehicle-homologation-pipeline
```

#### 2. Start Local Services

The project uses Docker Compose to run Spark, Kafka, and PostgreSQL locally.

```bash
# Start Spark cluster (from temp/spark directory if separate)
cd temp/spark && docker-compose up -d

# Start Kafka (requires Spark network)
cd ../kafka && docker-compose up -d

# Start PostgreSQL (from project root)
cd ../..
docker-compose up -d

# Verify all services are running
docker ps
# Should show: spark-master, spark-worker, spark-notebook,
#              kafka, zookeeper, vehicle-postgres
```

#### 3. Access Development Tools

| Service | URL |
|---------|-----|
| Jupyter Notebook | http://localhost:8888 |
| Kafka UI (optional) | http://localhost:8080 |
| PostgreSQL | localhost:5432 |

#### 4. Backend Development

```bash
cd backend
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate
pip install -r requirements.txt
uvicorn app.main:app --reload
```

The API will be available at http://localhost:8000 with docs at http://localhost:8000/docs

#### 5. Frontend Development

```bash
cd frontend
npm install
npm run dev
```

The frontend will be available at http://localhost:5173

---

## Development Workflow

### Git Branch Strategy

```
main (production)
 │
 ├── dev (integration)
 │    │
 │    ├── feature/<description>
 │    ├── bugfix/<description>
 │    └── infra/<description>
 │
 └── hotfix/* (emergency fixes)
```

### Commit Conventions

```
<type>(<scope>): <description>

Types: feat, fix, docs, style, refactor, test, chore, infra
Scopes: backend, frontend, spark, notebooks, terraform, pipeline
```

**Examples:**
- `feat(backend): add vehicle search endpoint`
- `fix(spark): correct transmission normalization logic`
- `infra(terraform): add application insights resource`

### Pull Request Process

1. Create feature branch from `dev`
2. Develop and test locally
3. Push and create PR to `dev`
4. Pass CodeRabbit AI review + manual review
5. Merge to `dev` after approval
6. Periodic releases from `dev` to `main`

### OpenSpec Workflow

This project uses OpenSpec for managing feature proposals:

```bash
# Create a new proposal
/openspec:proposal

# Implement an approved proposal
/openspec:apply

# Archive a completed proposal
/openspec:archive
```

---

## Data Pipeline

### Source Data Schema

All insurer CSV files share this structure:

| Column | Type | Description | Example |
|--------|------|-------------|---------|
| `origen_aseguradora` | String | Insurer ID | HDI, QUALITAS, ZURICH |
| `id_original` | String | Internal ID | 9146, 372340 |
| `marca` | String | Brand | ACURA, TOYOTA, BMW |
| `modelo` | String | Model | MDX, COROLLA, SERIE 3 |
| `anio` | Integer | Year | 2020, 2023, 2025 |
| `version_original` | String | Trim/spec | "PREMIUM, L4, 2.0L, AUT" |
| `transmision` | String | Transmission | AUTO, MANUAL |
| `activo` | String/Int | Active flag | 1, TRUE |

### Normalization Rules

1. **Brand**: Uppercase, remove accents, apply alias mapping
2. **Model**: Uppercase, remove accents, collapse multiple spaces
3. **Transmission**: Normalize to AUTO or MANUAL (infer from version if empty)
4. **commercial_hash**: `SHA-256(brand_norm|model_norm|year|transmission_norm)`

### Pipeline Flow

```
CSV Files (3 insurers, ~117K records)
    │
    ▼
[Batch Processing] → Normalize → commercial_hash → Staging Table
    │
    ▼
[ML Pipeline] → Random Forest → Classify (MATCH/NEW)
    │
    ├── MATCH → UPDATE existing record (link insurer data)
    └── NEW → INSERT new record
    │
    ▼
[Master Catalog] → PostgreSQL (~30-40K unique vehicles)
    │
    ▼
[Streaming] → Kafka Producer → Spark Consumer → Parquet → Power BI
```

---

## Deployment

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

### Deploying Infrastructure

```bash
cd infra/terraform

# Initialize Terraform
terraform init

# Plan for dev environment
terraform plan -var-file=dev.tfvars

# Apply changes
terraform apply -var-file=dev.tfvars
```

### CI/CD Pipelines

| Pipeline | Trigger | Stages |
|----------|---------|--------|
| Backend | `backend/**` changes | Build → Test → Deploy Dev → Deploy Prod |
| Frontend | `frontend/**` changes | Build → Test → Deploy Dev → Deploy Prod |
| Infrastructure | `infra/terraform/**` changes | Validate → Plan → Apply |

### Quality Gates

- **PR to Dev**: CodeRabbit AI review, unit tests, lint checks
- **Deploy to Dev**: Automatic on merge, integration tests
- **Deploy to Prod**: Manual approval required

---

## Contributing

1. Check `DEVELOPMENT_STEPS.md` for the current phase and pending tasks
2. Review `ROADMAP.md` for upcoming features and priorities
3. Follow the commit conventions and branch strategy
4. Ensure all tests pass before submitting a PR
5. Use OpenSpec for significant feature proposals

---

## Documentation

| Document | Description |
|----------|-------------|
| [PROJECT_DEFINITION.md](PROJECT_DEFINITION.md) | Comprehensive project specification |
| [ROADMAP.md](ROADMAP.md) | Development phases and proposals |
| [DEVELOPMENT_STEPS.md](DEVELOPMENT_STEPS.md) | Step-by-step checklist |
| [AGENTS.md](AGENTS.md) | AI assistant instructions |
| [openspec/project.md](openspec/project.md) | OpenSpec project context |

---

## License

This project is developed for academic purposes at ITESO as part of the DevOps and Big Data Processing courses, Autumn 2025.

---

*Generated with assistance from Claude Code*
