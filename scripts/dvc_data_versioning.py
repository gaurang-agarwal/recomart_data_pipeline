import os
import json
import yaml
import shutil
import logging
import subprocess
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Any, Optional
import pandas as pd

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    handlers=[
        logging.FileHandler("data_versioning.log"),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)


class DVCDataVersioning:
    """
    Comprehensive data versioning and lineage tracking system using DVC.
    
    This class manages:
    - Raw data versioning from archive
    - Transformed data versioning
    - Metadata and lineage tracking
    - DVC pipeline management
    """
    
    def __init__(self, base_path: str = "."):
        self.base_path = Path(base_path)
        self.data_path = self.base_path / "data"
        self.archive_path = self.data_path / "archive"
        self.local_lake_path = self.data_path / "local-lake"
        self.feature_store_path = self.data_path / "feature_store"
        self.metadata_path = self.base_path / "metadata"
        
        # Ensure directories exist
        self.metadata_path.mkdir(exist_ok=True)
        self.local_lake_path.mkdir(parents=True, exist_ok=True)
        
        # Initialize lineage tracking
        self.lineage_file = self.metadata_path / "data_lineage.json"
        self.version_registry = self.metadata_path / "version_registry.json"
        
    def initialize_dvc_repo(self) -> bool:
        """Initialize DVC repository if not already initialized."""
        try:
            # Check if DVC is already initialized
            if (self.base_path / ".dvc").exists():
                logger.info("DVC repository already initialized")
                return True
                
            # Initialize DVC
            result = subprocess.run(
                ["dvc", "init"],
                cwd=self.base_path,
                capture_output=True,
                text=True
            )
            
            if result.returncode == 0:
                logger.info("DVC repository initialized successfully")
                return True
            else:
                logger.error(f"Failed to initialize DVC: {result.stderr}")
                return False
                
        except Exception as e:
            logger.error(f"Error initializing DVC: {e}")
            return False
    
    def version_raw_data(self, execution_date: str) -> Dict[str, Any]:
        """
        Version raw data from archive and track metadata.
        
        Args:
            execution_date: Date string in YYYY-MM-DD format
            
        Returns:
            Dictionary containing versioning metadata
        """
        logger.info(f"Starting raw data versioning for date: {execution_date}")
        
        # Create versioned directory structure
        versioned_path = self.local_lake_path / "batch" / f"ingest_date={execution_date}"
        api_path = self.local_lake_path / "api" / f"ingest_date={execution_date}"
        
        versioned_path.mkdir(parents=True, exist_ok=True)
        api_path.mkdir(parents=True, exist_ok=True)
        
        # Copy and version raw data files
        raw_files = {
            "category_tree.csv": versioned_path / "category_tree.csv",
            "item_properties_part1.csv": versioned_path / "item_properties_part1.csv",
            "item_properties_part2.csv": versioned_path / "item_properties_part2.csv",
            "events.csv": api_path / "events.csv"
        }
        
        versioned_files = {}
        file_metadata = {}
        
        for source_file, target_path in raw_files.items():
            source_path = self.archive_path / source_file
            
            if source_path.exists():
                # Copy file to versioned location
                shutil.copy2(source_path, target_path)
                versioned_files[source_file] = str(target_path)
                
                # Collect file metadata
                stat = source_path.stat()
                file_metadata[source_file] = {
                    "source_path": str(source_path),
                    "versioned_path": str(target_path),
                    "size_bytes": stat.st_size,
                    "modified_time": datetime.fromtimestamp(stat.st_mtime).isoformat(),
                    "checksum": self._calculate_file_checksum(source_path)
                }
                
                logger.info(f"Versioned {source_file} -> {target_path}")
            else:
                logger.warning(f"Source file not found: {source_path}")
        
        # Merge item properties files if both parts exist
        if "item_properties_part1.csv" in versioned_files and "item_properties_part2.csv" in versioned_files:
            merged_path = versioned_path / "item_properties.csv"
            self._merge_item_properties(
                versioned_path / "item_properties_part1.csv",
                versioned_path / "item_properties_part2.csv",
                merged_path
            )
            versioned_files["item_properties.csv"] = str(merged_path)
            
            # Calculate metadata for merged file
            stat = merged_path.stat()
            file_metadata["item_properties.csv"] = {
                "source_path": "merged from part1 and part2",
                "versioned_path": str(merged_path),
                "size_bytes": stat.st_size,
                "modified_time": datetime.fromtimestamp(stat.st_mtime).isoformat(),
                "checksum": self._calculate_file_checksum(merged_path)
            }
        
        # Create version metadata
        version_metadata = {
            "version_id": f"raw_data_{execution_date}",
            "execution_date": execution_date,
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "data_type": "raw",
            "source": "archive",
            "files": file_metadata,
            "versioned_files": versioned_files,
            "total_files": len(versioned_files),
            "total_size_bytes": sum(meta["size_bytes"] for meta in file_metadata.values())
        }
        
        # Update version registry
        self._update_version_registry(version_metadata)
        
        # Track lineage
        self._track_data_lineage(
            operation="raw_data_versioning",
            inputs=list(file_metadata.keys()),
            outputs=list(versioned_files.keys()),
            metadata=version_metadata
        )
        
        logger.info(f"Raw data versioning completed. Versioned {len(versioned_files)} files")
        return version_metadata
    
    def add_to_dvc(self, file_paths: List[str]) -> bool:
        """Add files to DVC tracking."""
        try:
            for file_path in file_paths:
                if Path(file_path).exists():
                    result = subprocess.run(
                        ["dvc", "add", file_path],
                        cwd=self.base_path,
                        capture_output=True,
                        text=True
                    )
                    
                    if result.returncode == 0:
                        logger.info(f"Added {file_path} to DVC tracking")
                    else:
                        logger.error(f"Failed to add {file_path} to DVC: {result.stderr}")
                        return False
                else:
                    logger.warning(f"File not found for DVC tracking: {file_path}")
            
            return True
            
        except Exception as e:
            logger.error(f"Error adding files to DVC: {e}")
            return False
    
    def create_dvc_pipeline_stage(self, stage_name: str, stage_config: Dict[str, Any]) -> bool:
        """Create or update a DVC pipeline stage."""
        try:
            dvc_yaml_path = self.base_path / "dvc.yaml"
            
            # Load existing dvc.yaml or create new
            if dvc_yaml_path.exists():
                with open(dvc_yaml_path, 'r') as f:
                    dvc_config = yaml.safe_load(f) or {}
            else:
                dvc_config = {}
            
            # Ensure stages section exists
            if "stages" not in dvc_config:
                dvc_config["stages"] = {}
            
            # Add or update stage
            dvc_config["stages"][stage_name] = stage_config
            
            # Write back to dvc.yaml
            with open(dvc_yaml_path, 'w') as f:
                yaml.dump(dvc_config, f, default_flow_style=False, sort_keys=False)
            
            logger.info(f"DVC pipeline stage '{stage_name}' created/updated")
            return True
            
        except Exception as e:
            logger.error(f"Error creating DVC pipeline stage: {e}")
            return False
    
    def track_transformation_lineage(self, 
                                   transformation_name: str,
                                   input_files: List[str],
                                   output_files: List[str],
                                   transformation_params: Dict[str, Any],
                                   execution_date: str) -> Dict[str, Any]:
        """Track lineage for data transformations."""
        
        transformation_metadata = {
            "transformation_id": f"{transformation_name}_{execution_date}",
            "transformation_name": transformation_name,
            "execution_date": execution_date,
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "input_files": input_files,
            "output_files": output_files,
            "transformation_params": transformation_params,
            "data_type": "transformed"
        }
        
        # Track in lineage
        self._track_data_lineage(
            operation=transformation_name,
            inputs=input_files,
            outputs=output_files,
            metadata=transformation_metadata
        )
        
        # Update version registry
        self._update_version_registry(transformation_metadata)
        
        logger.info(f"Transformation lineage tracked: {transformation_name}")
        return transformation_metadata
    
    def get_data_lineage(self, data_id: Optional[str] = None) -> Dict[str, Any]:
        """Retrieve data lineage information."""
        try:
            if self.lineage_file.exists():
                with open(self.lineage_file, 'r') as f:
                    lineage_data = json.load(f)
                
                if data_id:
                    # Return specific lineage
                    return lineage_data.get("lineage", {}).get(data_id, {})
                else:
                    # Return all lineage data
                    return lineage_data
            else:
                return {}
                
        except Exception as e:
            logger.error(f"Error retrieving data lineage: {e}")
            return {}
    
    def get_version_history(self, data_type: Optional[str] = None) -> List[Dict[str, Any]]:
        """Get version history for data."""
        try:
            if self.version_registry.exists():
                with open(self.version_registry, 'r') as f:
                    registry_data = json.load(f)
                
                versions = registry_data.get("versions", [])
                
                if data_type:
                    # Filter by data type
                    versions = [v for v in versions if v.get("data_type") == data_type]
                
                # Sort by timestamp (newest first)
                versions.sort(key=lambda x: x.get("timestamp", ""), reverse=True)
                return versions
            else:
                return []
                
        except Exception as e:
            logger.error(f"Error retrieving version history: {e}")
            return []
    
    def _merge_item_properties(self, part1_path: Path, part2_path: Path, output_path: Path):
        """Merge item properties part files."""
        try:
            df1 = pd.read_csv(part1_path)
            df2 = pd.read_csv(part2_path)
            
            # Concatenate the dataframes
            merged_df = pd.concat([df1, df2], ignore_index=True)
            
            # Remove duplicates if any
            merged_df = merged_df.drop_duplicates()
            
            # Save merged file
            merged_df.to_csv(output_path, index=False)
            
            logger.info(f"Merged item properties: {len(df1)} + {len(df2)} = {len(merged_df)} rows")
            
        except Exception as e:
            logger.error(f"Error merging item properties: {e}")
            raise
    
    def _calculate_file_checksum(self, file_path: Path) -> str:
        """Calculate MD5 checksum for a file."""
        import hashlib
        
        hash_md5 = hashlib.md5()
        try:
            with open(file_path, "rb") as f:
                for chunk in iter(lambda: f.read(4096), b""):
                    hash_md5.update(chunk)
            return hash_md5.hexdigest()
        except Exception as e:
            logger.error(f"Error calculating checksum for {file_path}: {e}")
            return ""
    
    def _track_data_lineage(self, operation: str, inputs: List[str], outputs: List[str], metadata: Dict[str, Any]):
        """Track data lineage in JSON file."""
        try:
            # Load existing lineage data
            if self.lineage_file.exists():
                with open(self.lineage_file, 'r') as f:
                    lineage_data = json.load(f)
            else:
                lineage_data = {
                    "created": datetime.now(timezone.utc).isoformat(),
                    "lineage": {}
                }
            
            # Create lineage entry
            lineage_id = f"{operation}_{metadata.get('execution_date', 'unknown')}"
            lineage_entry = {
                "operation": operation,
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "inputs": inputs,
                "outputs": outputs,
                "metadata": metadata
            }
            
            lineage_data["lineage"][lineage_id] = lineage_entry
            lineage_data["last_updated"] = datetime.now(timezone.utc).isoformat()
            
            # Save lineage data
            with open(self.lineage_file, 'w') as f:
                json.dump(lineage_data, f, indent=2)
            
            logger.debug(f"Lineage tracked for operation: {operation}")
            
        except Exception as e:
            logger.error(f"Error tracking data lineage: {e}")
    
    def _update_version_registry(self, version_metadata: Dict[str, Any]):
        """Update version registry with new version metadata."""
        try:
            # Load existing registry
            if self.version_registry.exists():
                with open(self.version_registry, 'r') as f:
                    registry_data = json.load(f)
            else:
                registry_data = {
                    "created": datetime.now(timezone.utc).isoformat(),
                    "versions": []
                }
            
            # Add new version
            registry_data["versions"].append(version_metadata)
            registry_data["last_updated"] = datetime.now(timezone.utc).isoformat()
            registry_data["total_versions"] = len(registry_data["versions"])
            
            # Save registry
            with open(self.version_registry, 'w') as f:
                json.dump(registry_data, f, indent=2)
            
            logger.debug(f"Version registry updated with version: {version_metadata.get('version_id')}")
            
        except Exception as e:
            logger.error(f"Error updating version registry: {e}")


def main():
    """Main function to demonstrate data versioning and lineage tracking."""
    
    # Initialize versioning system
    dvc_versioning = DVCDataVersioning()
    
    # Load execution date from params.yaml
    try:
        with open("params.yaml", 'r') as f:
            params = yaml.safe_load(f)
        execution_date = params["ingest"]["date"]
    except (FileNotFoundError, KeyError):
        execution_date = datetime.now().strftime("%Y-%m-%d")
        logger.warning(f"params.yaml not found. Using current date: {execution_date}")
    
    logger.info(f"Starting data versioning for execution date: {execution_date}")
    
    # Initialize DVC repository
    if not dvc_versioning.initialize_dvc_repo():
        logger.error("Failed to initialize DVC repository")
        return
    
    # Version raw data
    raw_version_metadata = dvc_versioning.version_raw_data(execution_date)
    
    # Add versioned files to DVC tracking
    versioned_files = list(raw_version_metadata["versioned_files"].values())
    dvc_versioning.add_to_dvc(versioned_files)
    
    # Create DVC pipeline stages for data processing
    ingestion_stage = {
        "cmd": "python scripts/ingestor.py",
        "deps": [
            f"data/local-lake/batch/ingest_date={execution_date}/category_tree.csv",
            f"data/local-lake/batch/ingest_date={execution_date}/item_properties.csv",
            f"data/local-lake/api/ingest_date={execution_date}/events.csv",
            "scripts/ingestor.py"
        ],
        "params": ["ingest.date"],
        "outs": [
            "data/processed/ingested_data.json"
        ]
    }
    
    feature_engineering_stage = {
        "cmd": "python scripts/feature_store_manager.py",
        "deps": [
            f"data/local-lake/api/ingest_date={execution_date}/events.csv",
            f"data/local-lake/batch/ingest_date={execution_date}/category_tree.csv",
            f"data/local-lake/batch/ingest_date={execution_date}/item_properties.csv",
            "scripts/feature_store.py",
            "scripts/feature_store_manager.py"
        ],
        "params": ["ingest.date"],
        "outs": [
            "data/feature_store/metadata_registry.json",
            {"data/feature_store/feature_store.db": {"persist": True}}
        ]
    }
    
    # Create DVC pipeline stages
    dvc_versioning.create_dvc_pipeline_stage("data_ingestion", ingestion_stage)
    dvc_versioning.create_dvc_pipeline_stage("build_features", feature_engineering_stage)
    
    # Track transformation lineage
    transformation_metadata = dvc_versioning.track_transformation_lineage(
        transformation_name="feature_engineering",
        input_files=[
            f"data/local-lake/api/ingest_date={execution_date}/events.csv",
            f"data/local-lake/batch/ingest_date={execution_date}/category_tree.csv",
            f"data/local-lake/batch/ingest_date={execution_date}/item_properties.csv"
        ],
        output_files=[
            "data/feature_store/feature_store.db",
            "data/feature_store/metadata_registry.json"
        ],
        transformation_params={
            "execution_date": execution_date,
            "sample_size": 100000,
            "feature_types": ["user_features", "item_features", "user_item_features"]
        },
        execution_date=execution_date
    )
    
    logger.info("Data versioning and lineage tracking completed successfully")
    
    # Print summary
    print("\n" + "="*60)
    print("DATA VERSIONING AND LINEAGE SUMMARY")
    print("="*60)
    print(f"Execution Date: {execution_date}")
    print(f"Raw Data Version: {raw_version_metadata['version_id']}")
    print(f"Files Versioned: {raw_version_metadata['total_files']}")
    print(f"Total Size: {raw_version_metadata['total_size_bytes']:,} bytes")
    print(f"Transformation: {transformation_metadata['transformation_id']}")
    print("="*60)


if __name__ == "__main__":
    main()