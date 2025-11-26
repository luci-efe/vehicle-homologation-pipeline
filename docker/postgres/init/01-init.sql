-- Vehicle Homologation Pipeline - Database Initialization

-- Master Catalog Table
CREATE TABLE IF NOT EXISTS master_catalog (
    id SERIAL PRIMARY KEY,
    commercial_hash VARCHAR(64) UNIQUE NOT NULL,
    brand_norm VARCHAR(100) NOT NULL,
    model_norm VARCHAR(100) NOT NULL,
    year INTEGER NOT NULL,
    transmission_norm VARCHAR(20) NOT NULL,
    disponibilidad_json JSONB,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Staging Table for new vehicle entries before ML classification
CREATE TABLE IF NOT EXISTS staging_vehicles (
    id SERIAL PRIMARY KEY,
    origen VARCHAR(50) NOT NULL,
    id_original VARCHAR(50) NOT NULL,
    marca VARCHAR(100),
    modelo VARCHAR(100),
    anio INTEGER,
    version_original TEXT,
    transmision VARCHAR(50),
    brand_norm VARCHAR(100),
    model_norm VARCHAR(100),
    transmission_norm VARCHAR(20),
    commercial_hash VARCHAR(64),
    ml_prediction INTEGER,  -- 0=NEW, 1=MATCH
    ml_confidence FLOAT,
    processed_at TIMESTAMP,
    status VARCHAR(20) DEFAULT 'pending',  -- pending, classified, applied
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Indexes
CREATE INDEX idx_master_catalog_hash ON master_catalog(commercial_hash);
CREATE INDEX idx_master_catalog_brand ON master_catalog(brand_norm);
CREATE INDEX idx_master_catalog_year ON master_catalog(year);
CREATE INDEX idx_staging_status ON staging_vehicles(status);
CREATE INDEX idx_staging_hash ON staging_vehicles(commercial_hash);

-- Comments
COMMENT ON TABLE master_catalog IS 'Unified vehicle catalog with insurer availability';
COMMENT ON TABLE staging_vehicles IS 'Staging area for vehicles pending ML classification';
