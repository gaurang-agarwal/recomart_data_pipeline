import yaml

def update_params(new_date, params_path='params.yaml'):
    """
    Safely updates the ingest date in params.yaml for DVC lineage tracking.
    """
    # Load current params
    with open(params_path, 'r') as f:
        params = yaml.safe_load(f)
    
    # Update the nested dictionary
    if 'ingest' not in params:
        params['ingest'] = {}
    params['ingest']['date'] = new_date
    
    # Write back to file
    with open(params_path, 'w') as f:
        yaml.dump(params, f, default_flow_style=False)
    
    print(f"Updated DVC params: ingest.date = {new_date}")