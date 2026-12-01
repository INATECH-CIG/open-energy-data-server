"""
Central place to load config.yaml once. Modules import `config` from here
(some older modules still load config.yaml themselves).
"""

import yaml

with open("config.yaml", "r") as f:
    config = yaml.safe_load(f)
