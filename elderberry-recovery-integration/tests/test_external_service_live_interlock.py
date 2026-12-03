from unittest.mock import Mock

import pytest

from app.services.automatic_recovery_worker import (
    AutomaticRecoveryWorker,
)


def test_external_service_denied_before_observation():
    worker = object.__new__(AutomaticRecoveryWorker)

    worker._process_lock = Mock(
        spec_set=["assert_owned"]
    )

    with pytest.raises(
        PermissionError,
        match="EXTERNAL_SERVICE_PERSISTENT_FENCING_REQUIRED",
    ):
        worker.execute_external_service_stage(
            request=None,
            authorization=None,
        )

    worker._process_lock.assert_owned.assert_called()
