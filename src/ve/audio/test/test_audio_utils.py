from __future__ import annotations

from ve.testing.registry import selftest
from ve.audio.utils import (
    SpeechChunkCoalescer,
    chunk_text,
)


@selftest(domain="audio.utils", inline=True)
def test_chunk_text():
    samples = [
        "短文本",
        "Hello. World. This is a test.",
        "这是一个很长的中文句子。" * 100,
        "A" * 1000,
        "第一段\n第二段\n第三段",
    ]

    for sample in samples:
        result = chunk_text(
            sample,
            max_length=100,
        )

        assert result

        assert all(chunk.strip() for chunk in result)

        assert all(len(chunk) <= 100 for chunk in result), [
            len(chunk) for chunk in result
        ]


@selftest(domain="audio.utils", inline=True)
def test_xiaoai_segmenter_streaming_boundaries():
    coalescer = SpeechChunkCoalescer(
        first_chars=4,
        target_chars=8,
        max_chars=12,
    )
    assert coalescer.feed("你好，世") == []
    assert coalescer.feed("界。下一句") == ["你好，世界。"]
    assert coalescer.finish() == ["下一句"]


@selftest(domain="audio.utils", inline=True)
def test_xiaoai_segmenter_is_bounded_without_punctuation():
    coalescer = SpeechChunkCoalescer(
        first_chars=4,
        target_chars=8,
        max_chars=8,
    )
    output = coalescer.feed("一二三四五六七八九十")
    assert output == ["一二三四五六七八"]
    assert coalescer.finish() == ["九十"]
