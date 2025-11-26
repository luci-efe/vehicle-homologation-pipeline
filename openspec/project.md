# Vehicle Homologation Pipeline - Project Context

## Purpose

A dual-course college project integrating **DevOps** and **Big Data** disciplines. The system processes vehicle catalog data from multiple insurance companies, normalizes and matches records using machine learning, and provides a unified master catalog accessible via a web application.

### Business Problem
Insurance companies maintain independent vehicle catalogs with inconsistent naming conventions, formats, and identifiers. This project creates a unified "homologated" catalog that:
1. Ingests raw vehicle data from 3 insurers (HDI, Qualitas, Zurich)
2. Normalizes core attributes (brand, model, year, transmission)
3. Uses ML classification to match new entries to existing master records
4. Provides real-time streaming updates via Kafka
5. Exposes the master catalog through a web application

## Tech Stack

### Big Data Layer
- **Apache Spark** (PySpark) - Batch and stream processing
- **Spark MLlib** - Machine learning pipeline (Random Forest classification)
- **Kafka** - Message streaming for real-time vehicle ingestion
- **Jupyter Notebooks** - Interactive development and presentation
- **Docker** - Local Spark cluster orchestration

### Backend
- **Python 3.11+**
- **FastAPI** - REST API framework
- **SQLAlchemy** - ORM for PostgreSQL
- **Pydantic** - Data validation
- **Uvicorn** - ASGI server

### Frontend
- **React 18+** with TypeScript
- **TailwindCSS** - Styling
- **React Query** - Data fetching and caching
- **Vite** - Build tooling

### Infrastructure
- **Azure App Service** - Web app hosting (Dev + Prod)
- **Azure PostgreSQL** - Production database
- **Azure Blob Storage** - Production data lake
- **Azure Databricks** - Production Spark runtime
- **Azure Container Registry** - Docker image storage
- **Docker Hub** - Alternative container registry

### DevOps
- **Azure DevOps** - CI/CD pipelines, Backlog, Wiki
- **Terraform** - Infrastructure as Code
- **Docker** - Containerization
- **CodeRabbit** - AI code review

## Project Conventions

### Code Style

#### Python (Backend + Notebooks)
- Follow PEP 8 with max line length of 100 characters
- Use type hints for all function signatures
- Docstrings: Google style for public functions
- Imports: isort with black-compatible settings
- Formatting: black

#### TypeScript (Frontend)
- ESLint with Airbnb config
- Prettier for formatting
- Functional components with hooks
- Named exports preferred

#### Notebooks
- Clear markdown headers for each section
- Code cells should be executable top-to-bottom
- Helper functions in separate `.py` files, imported into notebooks
- Output cells should be cleared before commit (except for demonstration)

### Architecture Patterns

#### Data Pipeline
```
CSV (3 insurers)
    ↓
[Batch Processing] → Normalize → commercial_hash → Staging Table
    ↓
[ML Pipeline] → Random Forest → Classify (MATCH/NEW)
    ↓
    ├── MATCH → UPDATE existing record (link insurer data)
    └── NEW → INSERT new record
    ↓
[Master Catalog] → PostgreSQL (unified vehicle records)
    ↓
[Streaming] → Kafka Producer → Spark Consumer → Parquet → Power BI
```

#### Backend API
- RESTful design with OpenAPI documentation
- Repository pattern for data access
- Service layer for business logic
- DTOs for request/response models

#### Frontend
- Feature-based folder structure
- Container/Presenter component pattern
- Centralized state for catalog data

### Testing Strategy

#### Backend
- pytest for unit and integration tests
- Minimum 80% code coverage for new code
- API endpoint tests with TestClient
- Database tests with test fixtures

#### Frontend
- Jest + React Testing Library
- Component unit tests
- E2E tests with Playwright (optional)

#### Notebooks
- Assertions in cells for validation
- Sample data tests before full dataset runs

### Git Workflow

#### Branches
- `main` / `master` - Production-ready code
- `dev` - Integration branch for development
- `feature/<description>` - Feature development
- `bugfix/<description>` - Bug fixes
- `infra/<description>` - Infrastructure changes

#### Commit Conventions
```
<type>(<scope>): <description>

Types: feat, fix, docs, style, refactor, test, chore, infra
Scopes: backend, frontend, spark, notebooks, terraform, pipeline
```

#### PR Process
1. Create feature branch from `dev`
2. Develop and test locally
3. Push and create PR to `dev`
4. CodeRabbit review + manual review
5. Merge to `dev` after approval
6. Periodic merge from `dev` to `main` for releases

## Domain Context

### Vehicle Data Schema
All insurer CSVs share this structure:
- `origen_aseguradora` - Insurer identifier (HDI, QUALITAS, ZURICH)
- `id_original` - Insurer's internal vehicle ID
- `marca` - Brand (e.g., TOYOTA, FORD, BMW)
- `modelo` - Model name (e.g., COROLLA, F-150)
- `anio` - Year (integer, 2000-2026)
- `version_original` - Free-text trim/spec (e.g., "LE, L4, 2.0L, 150 HP, 4 PUERTAS, AUT")
- `transmision` - Transmission type (AUTO, MANUAL, or inferred)
- `activo` - Active flag (1/TRUE = active)

### Normalization Rules
- **Brand**: Uppercase, remove accents, apply alias mapping (e.g., "MERCEDES-BENZ" → "MERCEDES BENZ")
- **Model**: Uppercase, remove accents, collapse spaces
- **Transmission**: Normalize to AUTO or MANUAL based on keywords
- **commercial_hash**: SHA-256(brand|model|year|transmission) for deterministic matching

### ML Classification
- **Problem**: Binary classification - does new vehicle match existing master record?
- **Features**: brand_norm (encoded), model_norm (encoded), year, transmission_norm (encoded)
- **Algorithm**: Random Forest Classifier
- **Labels**: 0 = No match (INSERT), 1 = Match found (UPDATE/LINK)

### Data Volumes
- HDI: ~38,000 vehicle records
- Qualitas: ~40,000 vehicle records
- Zurich: ~39,000 vehicle records
- Total: ~117,000 records (master catalog after deduplication: ~30,000-40,000 unique vehicles)

## Important Constraints

### Academic Requirements

#### Big Data Deliverables
1. **Batch Processing Notebook** - CSV ingestion, normalization, PostgreSQL persistence
2. **Machine Learning Notebook** - Random Forest pipeline with evaluation metrics
3. **Structured Streaming Notebook** - Kafka producer/consumer with Parquet persistence + Power BI

#### DevOps Deliverables
1. Azure DevOps: Backlog, Wiki (diagrams, architecture), Repository
2. Terraform: Infrastructure as Code for all Azure resources
3. CI/CD Pipelines: Backend (Dev + Prod with unit tests), Frontend (Dev + Prod)
4. Docker Hub integration with service connection
5. APM: Traces, errors, metrics (CPU, Memory, Requests)

### Technical Constraints
- Spark notebooks must use `SparkUtils.generate_schema()` for schema definition
- Helper functions must be in separate Python files, imported into notebooks
- All ML work must use Spark MLlib (not scikit-learn)
- Azure resources must be created via Terraform
- Branch protection required for `main` and `dev`

### Budget Constraints
- Use Azure free tier where possible
- Databricks only for production demo
- Local Docker for development

## External Dependencies

### Azure Services
- Azure DevOps (free tier)
- Azure App Service (B1 or F1 tier)
- Azure Database for PostgreSQL (Basic tier)
- Azure Blob Storage (LRS)
- Azure Databricks (pay-per-use for demo)
- Azure Container Registry (Basic tier)

### Third-Party Services
- Docker Hub (free tier)
- CodeRabbit (free for open source)
- Power BI Desktop (free)

### Local Development
- Docker Desktop
- Docker Compose for Spark cluster + Kafka + PostgreSQL
- Python 3.11+ with venv
- Node.js 18+ with npm
