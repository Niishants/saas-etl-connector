from sqlalchemy import create_engine

from app.core.state_manager import StateManager


def test_failed_state_truncates_huge_error_message():
    engine = create_engine("sqlite://")
    state = StateManager(engine)
    state.init_schema()

    state.save_state("src", "stream", None, 0, "failed", error_message="e" * 10000)

    saved = state.get_state("src", "stream")
    assert saved["status"] == "failed"
    assert len(saved["error_message"]) == 4000
