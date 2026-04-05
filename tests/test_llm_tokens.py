from acty_core.telemetry.llm_tokens import cached_token_attributes, extract_cached_tokens


class DummyResponseOutput:
    def __init__(self, cache_read: int):
        self.response_metadata = {"token_usage": {"precached_prompt_tokens": cache_read}}


class DummyLLMResult:
    def __init__(self, message):
        self.generations = [[message]]


def test_extract_cached_tokens_prefers_token_usage() -> None:
    output = {"llm_output": {"token_usage": {"precached_prompt_tokens": 7}}}
    assert extract_cached_tokens(output) == 7


def test_extract_cached_tokens_usage_metadata_fallback() -> None:
    output = {"response_metadata": {"usage_metadata": {"cache_read": 3}}}
    assert extract_cached_tokens(output) == 3


def test_cached_token_attributes_empty_when_missing() -> None:
    assert cached_token_attributes({}) == {}


def test_cached_token_attributes_maps_keys() -> None:
    output = {"usage_metadata": {"input_token_details": {"cache_read": 5}}}
    attrs = cached_token_attributes(output)
    assert attrs["llm.token_count.prompt_details.cache_read"] == 5
    assert attrs["gen_ai.usage.details.precached_prompt_tokens"] == 5


def test_extract_cached_tokens_from_response_metadata() -> None:
    output = DummyResponseOutput(cache_read=7)
    assert extract_cached_tokens(output) == 7


def test_extract_cached_tokens_from_llm_result_generations() -> None:
    output = DummyLLMResult(DummyResponseOutput(cache_read=3))
    assert extract_cached_tokens(output) == 3
