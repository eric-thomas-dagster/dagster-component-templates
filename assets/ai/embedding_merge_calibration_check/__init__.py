"""EmbeddingMergeCalibrationCheckComponent -- precision/recall/F1 + threshold-sweep report
for knowledge_graph_builder's embedding_similarity_threshold merge decision, from a
human-labeled sample of its uncertain-band review log."""

from .component import EmbeddingMergeCalibrationCheckComponent

__all__ = ["EmbeddingMergeCalibrationCheckComponent"]
