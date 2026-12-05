"""GroundingCalibrationCheckComponent -- precision/recall/F1 + threshold-sweep report
for rag_grounding_check's per_row_grounded_threshold decision, from a
human-labeled sample of its uncertain-band review log."""

from .component import GroundingCalibrationCheckComponent

__all__ = ["GroundingCalibrationCheckComponent"]
