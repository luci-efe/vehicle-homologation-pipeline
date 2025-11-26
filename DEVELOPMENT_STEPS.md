# Vehicle Homologation Pipeline - Development Steps

A simple step-by-step checklist from start to finish.
For detailed proposal information, see `ROADMAP.md`.

---

## Phase 0: Initial Setup

### Local Environment
- [ ] Verify Spark is running (`docker ps` should show spark-master, spark-worker, spark-notebook)
- [ ] Start Kafka: `cd temp/kafka && docker-compose up -d`
- [ ] Start PostgreSQL: `docker-compose up -d` (from project root)
- [ ] Verify all services: `docker ps` (should show 6 containers)
- [ ] Access Jupyter: http://localhost:8888
- [ ] Access Kafka UI: http://localhost:8080 (optional)

### Git & Source Control
- [ ] Create GitHub repository
- [ ] Initialize git: `git init`
- [ ] Add files: `git add .`
- [ ] Initial commit: `git commit -m "chore: initial project setup"`
- [ ] Add remote: `git remote add origin <your-github-url>`
- [ ] Push: `git push -u origin main`
- [ ] Create dev branch: `git checkout -b dev && git push -u origin dev`

### Azure DevOps Setup
- [ ] Create Azure DevOps project
- [ ] Connect GitHub repository to Azure DevOps
- [ ] Create Azure service connection
- [ ] Create Docker Hub service connection
- [ ] Import pipeline YAMLs (backend, frontend, infrastructure)
- [ ] Set up Dev and Prod environments with approvals

---

## Phase 1: Batch Processing (Big Data Deliverable #1)

### Development
- [ ] Create proposal: `/openspec:proposal` → "Add batch processing with staging table output"
- [ ] Create folder structure: `spark/notebooks/final_project/batch_processing/`
- [ ] Create helper module: `spark/src/utils/normalization.py`
- [ ] Develop batch processing notebook
- [ ] Test with sample data
- [ ] Test with full dataset
- [ ] Verify data in PostgreSQL staging table
- [ ] Archive proposal: `/openspec:archive`

### Deliverable Checklist
- [ ] Notebook loads all 3 CSV files
- [ ] Schema defined with `SparkUtils.generate_schema()`
- [ ] Data cleaning and filtering implemented
- [ ] Brand/Model/Transmission normalization working
- [ ] commercial_hash generation working
- [ ] Data written to `staging_vehicles` table

---

## Phase 2: Machine Learning Pipeline (Big Data Deliverable #2)

### Development
- [ ] Create proposal: `/openspec:proposal` → "Add ML classification pipeline"
- [ ] Create folder: `spark/notebooks/final_project/ml/`
- [ ] Create helper module: `spark/src/utils/ml_pipeline.py`
- [ ] Develop ML notebook with all required sections
- [ ] Train Random Forest model
- [ ] Evaluate model metrics
- [ ] Save model to disk
- [ ] Test model loading and prediction
- [ ] Archive proposal: `/openspec:archive`

### Deliverable Checklist (100 points)
- [ ] **ML Algorithm Selection (10 pts)**: Random Forest justification documented
- [ ] **Dataset Description (20 pts)**: Schema, features, balance analysis
- [ ] **ML Training Process (30 pts)**: Pipeline with hyperparameters justified
- [ ] **ML Evaluation (20 pts)**: Accuracy, F1, Precision, Recall documented
- [ ] **Presentation Ready (20 pts)**: Can demo model loading and predictions

---

## Phase 3: Catalog Update Logic

### Development
- [ ] Create proposal: `/openspec:proposal` → "Add catalog update logic"
- [ ] Create notebook: `spark/notebooks/final_project/batch_processing/catalog_updater.ipynb`
- [ ] Implement logic to read classified vehicles from staging
- [ ] Implement MATCH → UPDATE existing record
- [ ] Implement NEW → INSERT new record
- [ ] Update staging status to 'applied'
- [ ] Test end-to-end flow
- [ ] Archive proposal: `/openspec:archive`

### Verification
- [ ] Staging vehicles marked as 'classified' are processed
- [ ] Master catalog updated correctly
- [ ] Insurer data linked in `disponibilidad_json`

---

## Phase 4: Structured Streaming (Big Data Deliverable #3)

### Development
- [ ] Create proposal: `/openspec:proposal` → "Add Kafka streaming pipeline"
- [ ] Create folder: `spark/notebooks/final_project/streaming_processing/`
- [ ] Create Kafka producer: `spark/src/producers/vehicle_producer.py`
- [ ] Develop streaming notebook
- [ ] Test producer → Kafka → consumer flow
- [ ] Verify Parquet output with partitions
- [ ] Create Power BI dashboard
- [ ] Archive proposal: `/openspec:archive`

### Deliverable Checklist (100 points)
- [ ] **Producer (30 pts)**: Python Kafka producer working
- [ ] **Consumer/Stream Creation (10 pts)**: Spark readStream from Kafka
- [ ] **Transformations (15 pts)**: Normalization and processing
- [ ] **Persistence (15 pts)**: Parquet with `partitionBy` working
- [ ] **Power BI Dashboard (10 pts)**: Dashboard created and connected
- [ ] **Presentation Ready (20 pts)**: Can demo producer/consumer live

---

## Phase 5: Backend API

### Development
- [ ] Create proposal: `/openspec:proposal` → "Add FastAPI backend"
- [ ] Create folder structure: `backend/app/`
- [ ] Implement database connection
- [ ] Implement vehicle endpoints
- [ ] Write unit tests
- [ ] Create Dockerfile
- [ ] Test locally: `uvicorn app.main:app --reload`
- [ ] Verify tests pass: `pytest --cov=app tests/`
- [ ] Archive proposal: `/openspec:archive`

### Endpoints to Implement
- [ ] `GET /api/vehicles` - List with pagination
- [ ] `GET /api/vehicles/{id}` - Get by ID
- [ ] `GET /api/vehicles/search` - Search by brand, model, year
- [ ] `GET /api/stats` - Catalog statistics
- [ ] `GET /health` - Health check

---

## Phase 6: Frontend Application

### Development
- [ ] Create proposal: `/openspec:proposal` → "Add React frontend"
- [ ] Create folder structure: `frontend/src/`
- [ ] Set up Vite + React + TypeScript
- [ ] Implement vehicle list page
- [ ] Implement search/filter functionality
- [ ] Implement vehicle detail page
- [ ] Style with TailwindCSS
- [ ] Create Dockerfile
- [ ] Test locally: `npm run dev`
- [ ] Archive proposal: `/openspec:archive`

### Pages to Implement
- [ ] Home page with vehicle list
- [ ] Search bar with filters
- [ ] Vehicle detail modal/page
- [ ] Insurer availability display

---

## Phase 7: Docker Hub Images

### Development
- [ ] Create proposal: `/openspec:proposal` → "Add Docker Hub images"
- [ ] Create/verify `backend/Dockerfile`
- [ ] Create/verify `frontend/Dockerfile`
- [ ] Build and test images locally
- [ ] Create Docker Hub repository
- [ ] Push images manually to verify
- [ ] Update pipelines to push automatically
- [ ] Archive proposal: `/openspec:archive`

### Docker Hub Verification
- [ ] `<username>/vehicle-homologation-backend:dev` pushed
- [ ] `<username>/vehicle-homologation-backend:latest` pushed
- [ ] `<username>/vehicle-homologation-frontend:dev` pushed
- [ ] `<username>/vehicle-homologation-frontend:latest` pushed

---

## Phase 8: Azure Deployment

### Infrastructure
- [ ] Create proposal: `/openspec:proposal` → "Add Azure deployment"
- [ ] Create Terraform state storage account
- [ ] Run `terraform init`
- [ ] Run `terraform plan -var-file=dev.tfvars`
- [ ] Run `terraform apply -var-file=dev.tfvars`
- [ ] Verify all resources in Azure Portal
- [ ] Archive proposal: `/openspec:archive`

### Azure Resources to Verify
- [ ] Resource Group created
- [ ] App Service Plan created
- [ ] Backend App Service running
- [ ] Frontend App Service running
- [ ] PostgreSQL server accessible
- [ ] Storage Account with containers
- [ ] Application Insights configured

---

## Phase 9: CI/CD Integration & Final Setup

### Pipeline Configuration
- [ ] Create proposal: `/openspec:proposal` → "Add CI/CD integration"
- [ ] Configure backend pipeline in Azure DevOps
- [ ] Configure frontend pipeline in Azure DevOps
- [ ] Configure infrastructure pipeline
- [ ] Set up environment approvals (Dev auto, Prod manual)
- [ ] Test full deployment cycle
- [ ] Archive proposal: `/openspec:archive`

### Azure DevOps Wiki
- [ ] Create project description page
- [ ] Add architecture diagram
- [ ] Add infrastructure diagram
- [ ] Add deployment diagram
- [ ] Document tech stack
- [ ] Document branch strategy

### APM Setup
- [ ] Configure Application Insights in backend
- [ ] Verify traces are being collected
- [ ] Verify errors are logged
- [ ] Create metric dashboard for CPU, Memory, Requests

---

## Final Verification & Presentation Prep

### Big Data Presentations
- [ ] **ML Presentation**: Load model, run predictions, explain metrics
- [ ] **Streaming Presentation**: Start producer, show consumer, display dashboard

### DevOps Presentation Checklist
- [ ] Can explain project and technology
- [ ] Can explain branch strategy
- [ ] Can make a code change
- [ ] Can create and authorize PR
- [ ] Can run Dev pipeline and show tests
- [ ] Can show project in Dev environment
- [ ] Can approve deployment to Prod
- [ ] Can show change in Production URL
- [ ] Can show APM (traces, errors, messages)
- [ ] Can show Azure metrics (CPU, Memory, Requests)

---

## Quick Commands Reference

```bash
# Start local services
cd temp/kafka && docker-compose up -d
cd .. && docker-compose up -d

# OpenSpec workflow
/openspec:proposal  # Create new proposal
/openspec:apply     # Implement approved proposal
/openspec:archive   # Archive completed proposal

# Backend development
cd backend
pip install -r requirements.txt
uvicorn app.main:app --reload
pytest --cov=app tests/

# Frontend development
cd frontend
npm install
npm run dev
npm test

# Terraform
cd infra/terraform
terraform init
terraform plan -var-file=dev.tfvars
terraform apply -var-file=dev.tfvars

# Git workflow
git checkout -b feature/<name>
git add . && git commit -m "feat: description"
git push -u origin feature/<name>
# Create PR in GitHub/Azure DevOps
```

---

**Total Proposals**: 9
**Estimated Phases**: 9

Good luck! 🚀
