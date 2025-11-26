# Vehicle Homologation Pipeline - Project Roadmap

## Overview

This roadmap outlines all steps and OpenSpec proposals needed to complete the project from start to finish.

---

## Phase 0: Setup (Current State)

### Completed
- [x] Project definition and architecture
- [x] OpenSpec configuration (`project.md`, `AGENTS.md`)
- [x] Terraform infrastructure definitions
- [x] Azure DevOps pipeline definitions
- [x] Docker Compose for local services

### Pending Setup Tasks

```bash
# 1. Start additional local services (Kafka + PostgreSQL)
cd vehicle-homologation-pipeline
docker-compose up -d

# 2. Verify services
docker ps  # Should show: vehicle-postgres, vehicle-kafka, vehicle-zookeeper

# 3. Create GitHub repo and push initial code
git init
git add .
git commit -m "chore: initial project setup"
git remote add origin <your-github-repo-url>
git push -u origin main

# 4. Create dev branch
git checkout -b dev
git push -u origin dev
```

---

## Phase 1: Big Data - Batch Processing Enhancement

### OpenSpec Proposal: `add-batch-processing-staging`

**Purpose**: Modify batch processing to output to staging table instead of directly to master catalog.

**Scope**:
- Update batch processing notebook to write to `staging_vehicles` table
- Add normalization helper functions as separate Python module
- Implement commercial_hash generation

**Files to create/modify**:
- `spark/notebooks/final_project/batch_processing/batch_processing.ipynb`
- `spark/src/utils/normalization.py`
- `spark/src/utils/spark_helpers.py`

**Command**: `/openspec:proposal` with description "Add batch processing with staging table output"

---

## Phase 2: Big Data - Machine Learning Pipeline

### OpenSpec Proposal: `add-ml-classification-pipeline`

**Purpose**: Create ML pipeline that classifies vehicles as MATCH or NEW.

**Scope**:
- Feature engineering (StringIndexer, VectorAssembler)
- Random Forest training with hyperparameter tuning
- Model evaluation (Accuracy, F1, Precision, Recall)
- Model persistence and loading
- Classification function for staging vehicles

**Files to create**:
- `spark/notebooks/final_project/ml/ml_classification.ipynb`
- `spark/src/utils/ml_pipeline.py`

**Key Sections** (per grading criteria):
1. ML Algorithm Selection (10 pts) - Random Forest justification
2. Dataset Description (20 pts) - Feature analysis, balance check
3. ML Training Process (30 pts) - Pipeline with hyperparameters
4. ML Evaluation (20 pts) - Metrics and interpretation
5. Presentation prep (20 pts) - Demo flow

**Command**: `/openspec:proposal` with description "Add ML classification pipeline for vehicle matching"

---

## Phase 3: Master Catalog Update Logic

### OpenSpec Proposal: `add-catalog-update-logic`

**Purpose**: Apply ML predictions to update master catalog.

**Scope**:
- Read classified vehicles from staging (where status='classified')
- For MATCH predictions: Update existing master record, add insurer to `disponibilidad_json`
- For NEW predictions: Insert new record into master catalog
- Update staging status to 'applied'

**Files to create/modify**:
- `spark/notebooks/final_project/batch_processing/catalog_updater.ipynb`
- `spark/src/utils/catalog_operations.py`

**Command**: `/openspec:proposal` with description "Add catalog update logic based on ML predictions"

---

## Phase 4: Big Data - Structured Streaming

### OpenSpec Proposal: `add-kafka-streaming-pipeline`

**Purpose**: Implement real-time vehicle ingestion via Kafka.

**Scope**:
- Kafka producer (Python script simulating insurer feed)
- Spark Structured Streaming consumer
- Real-time normalization and classification
- Parquet persistence with date partitioning
- Power BI dashboard connection

**Files to create**:
- `spark/notebooks/final_project/streaming_processing/streaming_pipeline.ipynb`
- `spark/src/producers/vehicle_producer.py`
- `spark/src/utils/streaming_helpers.py`

**Key Sections** (per grading criteria):
1. Producer (30 pts) - Kafka producer with JSON messages
2. Consumer/Stream Creation (10 pts) - Spark readStream from Kafka
3. Transformations (15 pts) - Normalization, enrichment
4. Persistence (15 pts) - Parquet with partitionBy
5. Power BI Dashboard (10 pts) - Visual summary
6. Presentation prep (20 pts) - Live demo flow

**Command**: `/openspec:proposal` with description "Add Kafka streaming pipeline with Spark consumer"

---

## Phase 5: Backend API

### OpenSpec Proposal: `add-backend-api`

**Purpose**: Create FastAPI backend for catalog access.

**Scope**:
- Project structure setup
- Database connection (SQLAlchemy)
- Vehicle CRUD endpoints
- Search and filter endpoints
- OpenAPI documentation
- Unit tests with pytest

**Files to create**:
```
backend/
├── app/
│   ├── __init__.py
│   ├── main.py
│   ├── config.py
│   ├── database.py
│   ├── models/
│   │   ├── __init__.py
│   │   └── vehicle.py
│   ├── routers/
│   │   ├── __init__.py
│   │   └── vehicles.py
│   ├── services/
│   │   ├── __init__.py
│   │   └── vehicle_service.py
│   └── schemas/
│       ├── __init__.py
│       └── vehicle.py
├── tests/
│   ├── __init__.py
│   ├── conftest.py
│   └── test_vehicles.py
├── requirements.txt
└── Dockerfile
```

**Endpoints**:
- `GET /api/vehicles` - List with pagination, search, filters
- `GET /api/vehicles/{id}` - Get vehicle details
- `GET /api/vehicles/search` - Search by brand, model, year
- `GET /api/stats` - Catalog statistics

**Command**: `/openspec:proposal` with description "Add FastAPI backend for vehicle catalog"

---

## Phase 6: Frontend Application

### OpenSpec Proposal: `add-frontend-catalog-viewer`

**Purpose**: Create React frontend for catalog browsing.

**Scope**:
- Project setup (Vite + React + TypeScript)
- Vehicle list page with search/filter
- Vehicle detail page
- Insurer availability display
- Responsive design with TailwindCSS

**Files to create**:
```
frontend/
├── src/
│   ├── components/
│   │   ├── VehicleCard.tsx
│   │   ├── VehicleList.tsx
│   │   ├── SearchBar.tsx
│   │   └── FilterPanel.tsx
│   ├── pages/
│   │   ├── HomePage.tsx
│   │   └── VehicleDetailPage.tsx
│   ├── services/
│   │   └── api.ts
│   ├── types/
│   │   └── vehicle.ts
│   ├── App.tsx
│   └── main.tsx
├── package.json
├── vite.config.ts
├── tailwind.config.js
└── Dockerfile
```

**Command**: `/openspec:proposal` with description "Add React frontend for vehicle catalog viewer"

---

## Phase 7: Docker Hub & Azure Infrastructure Deployment

### OpenSpec Proposal: `add-docker-hub-images`

**Purpose**: Create and push Docker images to Docker Hub (required for DevOps grading).

**Scope**:
- Create Dockerfiles for backend and frontend
- Set up Docker Hub account and repository
- Configure Docker Hub service connection in Azure DevOps
- Push images as part of CI/CD pipeline

**Docker Hub Requirements** (per DevOps instructions):
```
Docker Hub
├── vehicle-homologation-backend:latest
├── vehicle-homologation-backend:dev
├── vehicle-homologation-frontend:latest
└── vehicle-homologation-frontend:dev
```

**Files to create/modify**:
- `backend/Dockerfile`
- `frontend/Dockerfile`
- `.azure-pipelines/docker-build-push.yml`

**Command**: `/openspec:proposal` with description "Add Docker Hub images for backend and frontend"

---

### OpenSpec Proposal: `add-azure-deployment`

**Purpose**: Deploy infrastructure to Azure.

**Scope**:
- Azure DevOps project setup
- Service connections configuration (Azure + Docker Hub)
- Terraform state storage
- Deploy to Dev environment
- Verify all resources

**Tasks**:
1. Create Azure DevOps project
2. Connect GitHub repository
3. Create service connection for Azure
4. **Create service connection for Docker Hub**
5. Create storage account for Terraform state
6. Run infrastructure pipeline
7. Verify resources in Azure Portal

**Command**: `/openspec:proposal` with description "Add Azure deployment configuration"

---

## Phase 8: CI/CD Pipelines & Final Integration

### OpenSpec Proposal: `add-cicd-integration`

**Purpose**: Complete CI/CD setup and end-to-end testing.

**Scope**:
- Configure Azure DevOps pipelines
- Set up environment approvals
- Configure Application Insights
- End-to-end testing
- Documentation for Wiki

**Tasks**:
1. Import pipeline YAMLs to Azure DevOps
2. Configure Dev/Prod environments with approvals
3. Test full deployment cycle
4. Set up APM alerts
5. Create Wiki documentation

**Command**: `/openspec:proposal` with description "Add CI/CD integration and final configuration"

---

## Proposal Execution Order

| # | Proposal ID | Phase | Priority | Dependencies |
|---|------------|-------|----------|--------------|
| 1 | `add-batch-processing-staging` | 1 | Critical | None |
| 2 | `add-ml-classification-pipeline` | 2 | Critical | #1 |
| 3 | `add-catalog-update-logic` | 3 | Critical | #2 |
| 4 | `add-kafka-streaming-pipeline` | 4 | Critical | #1, #3 |
| 5 | `add-backend-api` | 5 | High | #3 |
| 6 | `add-frontend-catalog-viewer` | 6 | High | #5 |
| 7 | `add-docker-hub-images` | 7 | High | #5, #6 |
| 8 | `add-azure-deployment` | 7 | High | #7 |
| 9 | `add-cicd-integration` | 8 | High | #8 |

---

## Quick Reference: OpenSpec Commands

```bash
# Create a new proposal
/openspec:proposal
# Enter description when prompted, e.g., "Add batch processing with staging table output"

# Apply an approved proposal
/openspec:apply
# Select the proposal to implement

# Archive a completed proposal
/openspec:archive
# Select the proposal to archive
```

---

## Estimated Development Breakdown

| Phase | Description | Complexity |
|-------|-------------|------------|
| Phase 1 | Batch Processing Enhancement | Medium |
| Phase 2 | ML Classification Pipeline | High |
| Phase 3 | Catalog Update Logic | Medium |
| Phase 4 | Kafka Streaming Pipeline | High |
| Phase 5 | Backend API | Medium |
| Phase 6 | Frontend Application | Medium |
| Phase 7 | Azure Deployment | Medium |
| Phase 8 | CI/CD Integration | Low |

---

## Presentation Preparation

After all phases are complete, prepare for presentations:

### Big Data ML Presentation
- [ ] Load saved ML model
- [ ] Run predictions on test data
- [ ] Explain metrics
- [ ] Answer Q&A

### Big Data Streaming Presentation
- [ ] Start Kafka producer
- [ ] Show consumer processing
- [ ] Verify Parquet output
- [ ] Display Power BI dashboard

### DevOps Presentation
- [ ] Make code change
- [ ] Create and approve PR
- [ ] Show Dev pipeline execution
- [ ] Show unit test results
- [ ] Approve Prod deployment
- [ ] Show change in Production
- [ ] Display APM metrics
