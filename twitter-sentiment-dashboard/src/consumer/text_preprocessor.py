"""
text_preprocessor.py
Cleans raw tweet text before DistilBERT inference.
"""
import re


def preprocess_tweet(text: str) -> str:
    """Remove noise that degrades sentiment model accuracy."""
    if not isinstance(text, str):
        return ""
    text = re.sub(r"http\S+|www\S+", "", text)       # URLs
    text = re.sub(r"@\w+", "", text)                   # @mentions
    text = re.sub(r"#(\w+)", r"\1", text)              # keep hashtag word
    text = re.sub(r"[^\w\s'!?.,]", " ", text)         # special chars
    text = re.sub(r"\s+", " ", text).strip()
    return text[:512]                                   # DistilBERT max tokens
