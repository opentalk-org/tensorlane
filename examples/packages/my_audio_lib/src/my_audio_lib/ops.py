def extract_f0(pcm_16k: bytes) -> float:
    return 120.0 if pcm_16k else 0.0
