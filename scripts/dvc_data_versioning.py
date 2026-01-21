"""
DVC Data Versioning and Lineage Tracking Module

This module provides functionality for:
1. Data versioning using DVC
2. Metadata tracking for data lineage
3. Integration with the existing data pipeline
"""

import os
import json
import yaml
import logging
import subprocess
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Any, Optional
import hashlib
import pandas as pd

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

class DVCDataVersioning:
    """
    Handles data versioning and lineage tracking using DVC
    """
    
    def __init__(self, project_root: str = "/opt/airflow"):
        self.project_root = Path(project_root)
        self.dvc_root = self.project_root
        self.metadata_dir = self.project_root / "data" / "metadata"
        self.metadata_dir.mkdir(parents=True, exist_ok=True)
        
    def get_file_hash(self, file_path: str) -> str:
        """Calculate MD5 hash of a file for versioning"""
        hash_md5 = hashlib.md5()
        try:
            with open(file_path, "rb") as f:
                for chunk in iter(lambda: f.read(4096), b""):
                    hash_md5.update(chunk)
            return hash_md5.hexdigest()
        except FileNotFoundError:
            logging.warning(f"File not found: {file_path}")
            return ""
    
    def track_data_file(self, file_path: str, stage: str, execution_date: str) -> Dict[str, Any]:
        """
        Track a data file with DVC and record metadata
        
        Args:
            file_path: Path to the data file
            stage: Pipeline stage (ingestion, validation, feature_engineering, etc.)
            execution_date: Execution date for versioning
            
        Returns:
            Dictionary containing file metadata
        """
        file_path = Path(file_path)
        
        if not file_path.exists():
            logging.error(f"File does not exist: {file_path}")
            return {}
        
        # Calculate file metadata
        file_stats = file_path.stat()
        file_hash = self.get_file_hash(str(file_path))
        
        metadata = {
            "file_path": str(file_path),
            "file_name": file_path.name,
            "file_size": file_stats.st_size,
            "file_hash": file_hash,
            "stage": stage,
            "execution_date": execution_date,
            "created_at": datetime.fromtimestamp(file_stats.st_ctime).isoformat(),
            "modified_at": datetime.fromtimestamp(file_stats.st_mtime).isoformat(),
            "tracked_at": datetime.now(timezone.utc).isoformat(),
        }
        
        # Add to DVC tracking if not already tracked
        try:
            result = subprocess.run(
                ["dvc", "add", str(file_path)],
                cwd=self.dvc_root,
                capture_output=True,
                text=True
            )
            if result.returncode == 0:
                metadata["dvc_tracked"] = True
                logging.info(f"Successfully added {file_path} to DVC tracking")
            else:
                metadata["dvc_tracked"] = False
                logging.warning(f"Failed to add {file_path} to DVC: {result.stderr}")
        except Exception as e:
            metadata["dvc_tracked"] = False
            logging.error(f"Error adding {file_path} to DVC: {e}")
        
        return metadata
    
    def create_data_lineage_record(self, 
                                 stage: str,
                                 execution_date: str,
                                 input_files: List[str],
                                 output_files: List[str],
                                 transformations: List[str],
                                 parameters: Dict[str, Any] = None) -> Dict[str, Any]:
        """
        Create a comprehensive data lineage record
        
        Args:
            stage: Pipeline stage name
            execution_date: Execution date
            input_files: List of input file paths
            output_files: List of output file paths
            transformations: List of transformation descriptions
            parameters: Additional parameters used in the stage
            
        Returns:
            Dictionary containing lineage information
        """
        lineage_record = {
            "stage": stage,
            "execution_date": execution_date,
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "input_files": [],
            "output_files": [],
            "transformations": transformations,
            "parameters": parameters or {},
            "pipeline_version": "1.0.0"
        }
        
        # Track input files
        for file_path in input_files:
            file_metadata = self.track_data_file(file_path, f"{stage}_input", execution_date)
            if file_metadata:
                lineage_record["input_files"].append(file_metadata)
        
        # Track output files
        for file_path in output_files:
            file_metadata = self.track_data_file(file_path, f"{stage}_output", execution_date)
            if file_metadata:
                lineage_record["output_files"].append(file_metadata)
        
        return lineage_record
    
    def save_lineage_record(self, lineage_record: Dict[str, Any]) -> str:
        """
        Save lineage record to metadata directory
        
        Args:
            lineage_record: Lineage record dictionary
            
        Returns:
            Path to saved lineage file
        """
        stage = lineage_record["stage"]
        execution_date = lineage_record["execution_date"]
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        
        filename = f"lineage_{stage}_{execution_date}_{timestamp}.json"
        file_path = self.metadata_dir / filename
        
        with open(file_path, 'w') as f:
            json.dump(lineage_record, f, indent=2)
        
        logging.info(f"Lineage record saved: {file_path}")
        return str(file_path)
    
    def get_data_version_info(self, file_path: str) -> Dict[str, Any]:
        """
        Get version information for a tracked file
        
        Args:
            file_path: Path to the file
            
        Returns:
            Dictionary containing version information
        """
        try:
            # Get DVC file info
            result = subprocess.run(
                ["dvc", "status", file_path],
                cwd=self.dvc_root,
                capture_output=True,
                text=True
            )
            
            version_info = {
                "file_path": file_path,
                "dvc_status": result.stdout.strip() if result.returncode == 0 else "not_tracked",
                "current_hash": self.get_file_hash(file_path),
                "checked_at": datetime.now(timezone.utc).isoformat()
            }
            
            return version_info
            
        except Exception as e:
            logging.error(f"Error getting version info for {file_path}: {e}")
            return {"error": str(e)}
    
    def create_data_catalog(self, execution_date: str) -> Dict[str, Any]:
        """
        Create a comprehensive data catalog for the current execution
        
        Args:
            execution_date: Execution date
            
        Returns:
            Dictionary containing data catalog information
        """
        catalog = {
            "execution_date": execution_date,
            "created_at": datetime.now(timezone.utc).isoformat(),
            "datasets": {},
            "pipeline_stages": []
        }
        
        # Define data paths to catalog
        data_paths = {
            "raw_data": [
                "data/archive/category_tree.csv",
                "data/archive/events.csv", 
                "data/archive/item_properties_part1.csv",
                "data/archive/item_properties_part2.csv"
            ],
            "processed_data": [
                "data/input/raw/",
                "data/feature_store/"
            ]
        }
        
        for category, paths in data_paths.items():
            catalog["datasets"][category] = []
            for path in paths:
                full_path = self.project_root / path
                if full_path.exists():
                    version_info = self.get_data_version_info(str(full_path))
                    catalog["datasets"][category].append(version_info)
        
        return catalog
    
    def update_params_file(self, execution_date: str, additional_params: Dict[str, Any] = None):
        """
        Update the params.yaml file with current execution parameters
        
        Args:
            execution_date: Current execution date
            additional_params: Additional parameters to include
        """
        params_file = self.project_root / "params.yaml"
        
        try:
            # Load existing params
            if params_file.exists():
                with open(params_file, 'r') as f:
                    params = yaml.safe_load(f) or {}
            else:
                params = {}
            
            # Update with current execution info
            params["execution_date"] = execution_date
            params["last_updated"] = datetime.now(timezone.utc).isoformat()
            
            if additional_params:
                params.update(additional_params)
            
            # Save updated params
            with open(params_file, 'w') as f:
                yaml.dump(params, f, default_flow_style=False, indent=2)
            
            logging.info(f"Updated params file: {params_file}")
            
        except Exception as e:
            logging.error(f"Error updating params file: {e}")

def track_ingestion_stage(execution_date: str, base_path: str, files: Dict[str, str]):
    """
    Track the data ingestion stage with DVC
    
    Args:
        execution_date: Execution date
        base_path: Base path for data
        files: Dictionary of file names
    """
    versioning = DVCDataVersioning()
    
    input_files = [
        f"data/archive/{files['category']}",
        f"data/archive/{files['item']}",
        f"data/archive/{files['events']}"
    ]
    
    output_files = [
        f"{base_path}/batch/{execution_date}/{files['category']}",
        f"{base_path}/batch/{execution_date}/{files['item']}",
        f"{base_path}/api/{execution_date}/{files['events']}"
    ]
    
    transformations = [
        "File copy from archive to input directory",
        "Data cleaning and standardization",
        "Column name normalization"
    ]
    
    lineage_record = versioning.create_data_lineage_record(
        stage="data_ingestion",
        execution_date=execution_date,
        input_files=input_files,
        output_files=output_files,
        transformations=transformations
    )
    
    versioning.save_lineage_record(lineage_record)
    versioning.update_params_file(execution_date)
    
    logging.info(f"Data ingestion stage tracked for {execution_date}")

def track_feature_engineering_stage(execution_date: str, db_path: str):
    """
    Track the feature engineering stage with DVC
    
    Args:
        execution_date: Execution date
        db_path: Path to feature store database
    """
    versioning = DVCDataVersioning()
    
    input_files = [
        f"data/input/raw/category_tree.csv",
        f"data/input/raw/item_properties.csv",
        f"data/input/raw/events.csv"
    ]
    
    output_files = [
        f"{db_path}/feature_store.db",
        f"{db_path}/metadata_registry.json"
    ]
    
    transformations = [
        "Data merging and joins",
        "Time-based feature extraction", 
        "User behavior aggregation",
        "Item popularity metrics computation",
        "User-item interaction features",
        "Feature storage in SQLite database"
    ]
    
    lineage_record = versioning.create_data_lineage_record(
        stage="feature_engineering",
        execution_date=execution_date,
        input_files=input_files,
        output_files=output_files,
        transformations=transformations
    )
    
    versioning.save_lineage_record(lineage_record)
    
    logging.info(f"Feature engineering stage tracked for {execution_date}")

if __name__ == "__main__":
    # Example usage
    versioning = DVCDataVersioning()
    
    # Create a sample data catalog
    catalog = versioning.create_data_catalog("2026-01-20")
    print(json.dumps(catalog, indent=2))