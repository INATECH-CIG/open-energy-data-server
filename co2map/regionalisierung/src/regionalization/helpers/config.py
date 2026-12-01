import pandas as pd
from pathlib import Path
import yaml

def load_config_file(config_path):
    '''
    Load the data configuration from a YAML file.
    
    Parameters
    ----------
    config_path : str or Path
        Path to the configuration YAML file.
    
    Returns
    -------
    dict
        The loaded configuration.
    '''
    # load the YAML configuration file
    with Path(config_path).open("r", encoding="utf-8") as f:
        config = yaml.safe_load(f)

    # check if the config is empty or invalid
    if config is None:
        raise ValueError(f"Config file is empty or invalid: {config_path}")

    return config

def load_state_codes(config_path):
    '''
    Load state codes from the configuration file.
    
    Parameters
    ----------
    config_path : str or Path
        Path to the configuration YAML file.
        
    Returns
    -------
    dict
        Dictionary mapping state names to their codes.
    '''
    config = load_config_file(config_path)
    return config["state_codes"]


def nuts1_to_state_map(config_path):
    '''
    Load state acronyms from NUTS1 codes.
    
    Parameters
    ----------
    config_path : str or Path
        Path to the configuration YAML file.
        
    Returns
    -------
    dict
        Dictionary mapping state names to their holiday subdivisions.
    '''
    config = load_config_file(config_path)
    return config["nuts1_to_state"]


def load_month_map(config_path):
    '''
    Load month mapping from the configuration file.
    
    Parameters
    ----------
    config_path : str or Path
        Path to the configuration YAML file.
        
    Returns
    -------
    dict
        Dictionary mapping month numbers to month names.
    '''
    config = load_config_file(config_path)
    return config["month_names"]

def load_code_mapping(config_path):
    '''
    Load code to NUTS mapping from the configuration file.
    
    Parameters
    ----------
    config_path : str or Path
        Path to the configuration YAML file.
        
    Returns
    -------
    dict
        Dictionary mapping codes to NUTS regions.
    '''
    config = load_config_file(config_path)
    return config["code_to_nuts"]

def load_config(config_path):
    config = load_config_file(config_path)
    return config['data_household'], config['data_agriculture'], config['data_industry'], config['files']
