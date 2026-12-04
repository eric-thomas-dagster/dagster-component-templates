"""RetrievalRelevanceCalibrationCheckComponent -- precision/recall/F1 + threshold-sweep report
for vector_store_query's score_threshold keep/drop decision, from a human-labeled sample of
its uncertain-band review log. Direction-aware for relevance_score/score (higher is better)
vs distance (lower is better)."""

from .component import RetrievalRelevanceCalibrationCheckComponent

__all__ = ["RetrievalRelevanceCalibrationCheckComponent"]
