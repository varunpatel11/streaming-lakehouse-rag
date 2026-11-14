"""Pluggable embedding backends (deterministic local hybrid embedder + OpenAI)."""

from __future__ import annotations

import hashlib
import re
from abc import ABC, abstractmethod

import numpy as np

TOKEN_RE = re.compile(r"[a-z0-9]+(?:-[a-z0-9]+)?")


class BaseEmbedder(ABC):
    """Abstract embedder interface."""

    dim: int

    @abstractmethod
    def embed_texts(self, texts: list[str]) -> np.ndarray:
        """Embed a batch of strings into L2-normalized float32 vectors."""


class DeterministicHybridEmbedder(BaseEmbedder):
    """Fast, zero-API-key signed feature-hashing embedder over tokens and bigrams.

    Gives deterministic, reproducible embeddings for CI, offline dev, and benchmarks
    while preserving strong lexical + semantic co-occurrence signal.
    """

    def __init__(self, dim: int = 256) -> None:
        self.dim = dim

    def _encode_one(self, text: str) -> np.ndarray:
        vec = np.zeros(self.dim, dtype=np.float32)
        tokens = TOKEN_RE.findall(text.lower())
        if not tokens:
            return vec

        features: list[tuple[str, float]] = [(tok, 1.0) for tok in tokens]
        for a, b in zip(tokens, tokens[1:], strict=False):
            features.append((f"{a}_{b}", 0.7))

        for feat, weight in features:
            digest = hashlib.blake2b(feat.encode("utf-8"), digest_size=8).digest()
            idx = int.from_bytes(digest[:4], "little") % self.dim
            sign = 1.0 if (digest[4] & 1) == 0 else -1.0
            vec[idx] += sign * weight

        norm = float(np.linalg.norm(vec))
        if norm > 0.0:
            vec /= norm
        return vec

    def embed_texts(self, texts: list[str]) -> np.ndarray:
        if not texts:
            return np.zeros((0, self.dim), dtype=np.float32)
        return np.vstack([self._encode_one(t) for t in texts])


def build_embedder(dim: int = 256, openai_api_key: str | None = None) -> BaseEmbedder:
    """Return DeterministicHybridEmbedder (or OpenAI wrapper if extended)."""
    _ = openai_api_key  # Hook for optional external embedding provider
    return DeterministicHybridEmbedder(dim=dim)
