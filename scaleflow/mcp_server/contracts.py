from datetime import datetime
from typing import Annotated, Literal

from pydantic import AfterValidator, BaseModel, ConfigDict, Field, JsonValue


def check_bigint(value: str) -> str:
    if int(value) > 2**63 - 1:
        raise ValueError("ID exceeds the supported range")
    return value


TaskId = Annotated[str, Field(pattern=r"^[1-9][0-9]{0,18}$"), AfterValidator(check_bigint)]
TaskState = Literal["PENDING", "PROCESSING", "COMPLETED", "FAILED"]


class ToolInput(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)


class SubmitInput(ToolInput):
    title: str = Field(min_length=1, max_length=255, pattern=r"\S")
    payload: JsonValue
    idempotency_key: str = Field(pattern=r"^[A-Za-z0-9._:-]{1,128}$")
    priority: int = Field(default=3, ge=-(2**31), le=2**31 - 1)


class StatusInput(ToolInput):
    task_id: TaskId


class Submission(BaseModel):
    task_id: TaskId
    status: Literal["PENDING"]


class TaskStatus(BaseModel):
    task_id: TaskId
    status: TaskState
    retry_count: int
    updated_at: datetime | None


class QueueStats(BaseModel):
    lag: int | None
    pending: int | None
    dead_letter_count: int


class ToolFailure(Exception):
    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code
