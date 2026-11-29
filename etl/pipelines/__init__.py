"""Pipeline registry.  Imports are lazy so a run only needs the client
library of the engine it actually uses."""
from __future__ import annotations

import importlib

from etl.pipelines.base import Pipeline

_REGISTRY = {
    "mongodb":   ("etl.pipelines.mongodb_pipeline", "MongoDBPipeline"),
    "hive":      ("etl.pipelines.hive_pipeline", "HivePipeline"),
    "pig":       ("etl.pipelines.pig_pipeline", "PigPipeline"),
    "mapreduce": ("etl.pipelines.mapreduce_pipeline", "MapReducePipeline"),
}

DISPLAY_NAMES = {"pig": "Apache Pig", "mapreduce": "Hadoop MapReduce",
                 "mongodb": "MongoDB", "hive": "Apache Hive"}


def get_pipeline_class(name: str) -> type[Pipeline]:
    try:
        module_name, class_name = _REGISTRY[name]
    except KeyError:
        raise ValueError(f"unknown pipeline '{name}', choose one of {sorted(_REGISTRY)}") from None
    return getattr(importlib.import_module(module_name), class_name)


def is_implemented(name: str) -> bool:
    return bool(getattr(get_pipeline_class(name), "implemented", True))
