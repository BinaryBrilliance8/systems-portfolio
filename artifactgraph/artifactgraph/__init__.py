"""Deterministic local artifact pipelines with verified content-addressed reuse."""
from .engine import PipelineError, run_pipeline

__all__ = ["PipelineError", "run_pipeline"]
__version__ = "1.0.0"
