
import pytest

from src.utils.spark_session import get_spark_session


@pytest.fixture(scope="session")
def spark():
    session = get_spark_session("OnlineRetailTests")
    session.sparkContext.setLogLevel("ERROR")

    yield session

    session.stop()
