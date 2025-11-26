<!-- OPENSPEC:START -->
# OpenSpec Instructions

These instructions are for AI assistants working in this project.

Always open `@/openspec/AGENTS.md` when the request:
- Mentions planning or proposals (words like proposal, spec, change, plan)
- Introduces new capabilities, breaking changes, architecture shifts, or big performance/security work
- Sounds ambiguous and you need the authoritative spec before coding

Use `@/openspec/AGENTS.md` to learn:
- How to create and apply change proposals
- Spec format and conventions
- Project structure and guidelines

Keep this managed block so 'openspec update' can refresh the instructions.

<!-- OPENSPEC:END -->

# Vehicle Homologation Pipeline - Agent Instructions

## Project Overview
This is a dual-course college project (DevOps + Big Data) that processes vehicle catalog data from insurance companies, normalizes records using machine learning, and provides a unified master catalog via a web application.

## Key Files and Directories

### Configuration
- `openspec/project.md` - Full project context, tech stack, conventions
- `CLAUDE.md` - Claude Code specific instructions
- `.claude/` - Claude Code configuration

### Data
- `data/raw/` - Original CSV files from insurers (hdi-origin.csv, qualitas-origin.csv, zurich-origin.csv)
- `data/processed/` - Normalized and processed data
- `data/ml/` - ML training/test datasets

### Spark/Notebooks
- `spark/notebooks/` - Jupyter notebooks for Big Data deliverables
- `spark/src/` - Python helper modules for notebooks

### Backend
- `backend/` - FastAPI application
- `backend/app/` - Application code (routers, models, services)
- `backend/tests/` - pytest test files

### Frontend
- `frontend/` - React TypeScript application
- `frontend/src/` - Source code

### Infrastructure
- `infra/terraform/` - Terraform IaC for Azure resources
- `docker/` - Docker configurations
- `docker-compose.yml` - Local development environment

## Subagent Specializations

When working on this project, use specialized subagents for efficiency:

### Spark/Data Engineering Tasks
When working on:
- Jupyter notebook development
- PySpark transformations
- Data normalization logic
- Kafka producer/consumer
- SparkML pipelines

Reference:
- `planning-context/bigdata-examples/` - Example notebooks
- `spark/notebooks/` - Project notebooks
- `openspec/project.md` - Schema definitions

### Backend API Tasks
When working on:
- FastAPI routes and endpoints
- Database models and migrations
- Service layer logic
- API testing

Reference:
- `backend/` - Application structure
- `openspec/project.md` - API conventions

### Frontend Tasks
When working on:
- React components
- State management
- API integration
- Styling with TailwindCSS

Reference:
- `frontend/` - Application structure
- Design system conventions in `openspec/project.md`

### Infrastructure/DevOps Tasks
When working on:
- Terraform configurations
- Azure DevOps pipelines
- Docker configurations
- CI/CD workflows

Reference:
- `infra/terraform/` - Terraform modules
- `.azure-pipelines/` - Pipeline definitions
- `planning-context/devops-proposal-inspo/` - Architecture reference

## Domain-Specific Guidance

### Vehicle Data Processing
1. All CSVs have same schema: origen_aseguradora, id_original, marca, modelo, anio, version_original, transmision, activo
2. Use `SparkUtils.generate_schema()` for schema definitions
3. Normalization: uppercase, remove accents, apply aliases
4. commercial_hash = SHA-256(brand|model|year|transmission)

### ML Classification
- Algorithm: Random Forest Classifier (Spark MLlib)
- Problem: Binary classification (match existing vs new entry)
- Features: brand_norm, model_norm, year, transmission_norm (all encoded)
- Evaluation: Accuracy, F1 Score, Precision, Recall

### Kafka Streaming
- Topic naming: `vehicle-catalog-<insurer>`
- Message format: JSON with vehicle schema
- Consumer: Spark Structured Streaming
- Output: Parquet files partitioned by date

## Coding Standards

### Python
- PEP 8 compliant, max 100 chars
- Type hints required
- Google-style docstrings
- Formatting: black, isort

### TypeScript
- Strict mode enabled
- ESLint + Prettier
- Functional components with hooks

### Notebooks
- Helper functions in separate .py files
- Clear markdown section headers
- Executable top-to-bottom

### Git
- Conventional commits: `<type>(<scope>): <description>`
- Feature branches: `feature/<description>`
- PRs require review before merge to dev

## Common Tasks Reference

### Local Development Setup
```bash
# Start local services
docker-compose up -d

# Backend
cd backend && pip install -r requirements.txt && uvicorn app.main:app --reload

# Frontend
cd frontend && npm install && npm run dev

# Spark notebooks
cd spark && jupyter notebook
```

### Running Tests
```bash
# Backend
cd backend && pytest --cov=app tests/

# Frontend
cd frontend && npm test
```

### Terraform
```bash
cd infra/terraform
terraform init
terraform plan -var-file=dev.tfvars
terraform apply -var-file=dev.tfvars
```
