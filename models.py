# models.py
from pydantic import BaseModel, Field
from typing import Optional

# --- Pydantic模型：请求体 ---
# --- Pydantic Model for Request Body ---
class InferRequest(BaseModel):
    """
    推理请求的数据模型。
    Data model for an inference request.
    """
    scenario_id: str = Field(..., description="用于处理的场景ID。The scenario ID for processing.") #
    user_prompt: Optional[str] = Field(None, description="可选的用户提示，用于推理。Optional user prompt for inference.")
    stream: Optional[bool] = Field(False, description="是否以流式传输返回结果。Whether to return the result in a stream.")