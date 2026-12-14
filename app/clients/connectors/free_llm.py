"""Client LLM dùng chung cho kết nối FreeLLMAPI và các luồng agent."""

from langchain_openai import ChatOpenAI
from pydantic import SecretStr

from app.core.config import settings
from app.core.secrets import read_secret

# Thời gian chờ tối đa (giây) và số lần thử lại của mọi client ChatOpenAI.
LLM_TIMEOUT_SECONDS = 60.0
LLM_MAX_RETRIES = 2

# Nhiệt độ mặc định cho luồng dùng tool: 0 để kết quả ổn định.
DEFAULT_LLM_TEMPERATURE = 0.0


def build_chat_model(
    *,
    base_url: str,
    api_key: str | SecretStr,
    model: str,
    temperature: float | None = None,
    max_tokens: int | None = None,
    timeout: float = LLM_TIMEOUT_SECONDS,
) -> ChatOpenAI:
    """Dựng ChatOpenAI với timeout (mặc định 60 giây) và số lần thử lại thống nhất."""
    return ChatOpenAI(
        base_url=base_url,
        api_key=api_key,
        model=model,
        temperature=temperature,
        max_tokens=max_tokens,
        timeout=timeout,
        max_retries=LLM_MAX_RETRIES,
    )


def create_llm_client(
    temperature: float = DEFAULT_LLM_TEMPERATURE,
) -> ChatOpenAI:
    """Tạo client LLM theo cấu hình của ứng dụng."""

    url = settings.freellm_api_url.strip()
    token = read_secret(settings.freellm_api_key)

    if not url or not token:
        raise ValueError("Set FREELLM_API_URL and FREELLM_API_KEY.")

    return build_chat_model(
        base_url=url,
        api_key=token,
        model=settings.freellm_model,
        temperature=temperature,
    )
