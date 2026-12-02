import os
import requests
import time
from datetime import datetime, timezone
from typing import Dict, Any, Optional, List, Callable, TypeVar
from pydantic import Field
from dagster import get_dagster_logger, ConfigurableResource, AssetKey
from tenacity import (
    Retrying,
    RetryCallState,
    retry_if_exception,
    stop_after_attempt,
    wait_exponential,
)

T = TypeVar("T")

# HTTP statuses that indicate the server is temporarily unavailable and worth retrying.
RETRYABLE_HTTP_STATUSES = {502, 503, 504}


def is_transient_request_error(exc: BaseException) -> bool:
    """True for DNS/connection/timeout failures and 5xx gateway errors, which are worth retrying.
    Auth failures and 4xx client errors are not retried."""
    if isinstance(exc, (requests.ConnectionError, requests.Timeout)):
        return True
    if isinstance(exc, requests.HTTPError):
        response = exc.response
        return response is not None and response.status_code in RETRYABLE_HTTP_STATUSES
    return False

SLACK_CHANNEL = os.environ.get("SLACK_SIMS_CHANNEL", "#test")


def _asset_label(asset_key=None, run_data=None) -> Optional[str]:
    """Label identifying the asset for logs and Slack; falls back to the run's S3 output key_prefix."""
    if asset_key is not None:
        if isinstance(asset_key, AssetKey):
            return asset_key.to_user_string()
        return str(asset_key)
    output_template = (run_data or {}).get("output_template") or {}
    key_prefix = output_template.get("key_prefix")
    return f"output prefix {key_prefix}" if key_prefix else None


class ResourceWithResilientSimsConfiguration(ConfigurableResource):
    """Base configuration for ResilientSIMS API"""
    RESILIENTSIMS_SERVER_URL: str = Field(
        default="https://sims.resilientservice.mooo.com",
        description="Base URL for ResilientSIMS API"
    )
    RESILIENTSIMS_API_PATH: str = Field(
        default="/api/v1",
        description="Base URL for ResilientSIMS API"
    )
    RESILIENTSIMS_USERNAME: str = Field(
        description="Username for ResilientSIMS API authentication"
    )
    RESILIENTSIMS_PASSWORD: str = Field(
        description="Password for ResilientSIMS API authentication"
    )
    RESILIENTSIMS_SIMULATOR_ID: int = Field(
        description="identifier of the simulator to run. List simulators api/v1/simulators/"
    )
    RESILIENTSIMS_BUCKET: str = Field(
        description="S3 bucket for output"
    )
    RESILIENTSIMS_RETRY_ATTEMPTS: int = Field(
        default=5,
        description="Total attempts for each ResilientSIMS HTTP call before giving up (1 = no retry)"
    )
    RESILIENTSIMS_RETRY_FIRST_WAIT_SECONDS: int = Field(
        default=90,
        description="Seconds to wait before the first retry; each later wait doubles, capped by RESILIENTSIMS_RETRY_MAX_WAIT_SECONDS"
    )
    RESILIENTSIMS_RETRY_MAX_WAIT_SECONDS: int = Field(
        default=600,
        description="Upper bound on the wait between retries, in seconds"
    )
class ResilientSimsResource(ResourceWithResilientSimsConfiguration):
    """Resource for interacting with ResilientSIMS API"""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._session = None
        self._auth_token = None


    def _get_session(self) -> requests.Session:
        """Get or create HTTP session with authentication"""
        if self._session is None:
            self._session = requests.Session()
            try:
                self._authenticate()
            except requests.RequestException:
                # Drop the half-initialised session so the next attempt starts clean
                self._session = None
                raise
        return self._session

    def _reset_session(self) -> None:
        """Forget the current session so the next call re-authenticates."""
        if self._session is not None:
            try:
                self._session.close()
            except Exception:
                pass
        self._session = None
        self._auth_token = None

    def _with_retry(self, description: str, fn: Callable[[], T]) -> T:
        """Run ``fn`` with tenacity retries on transient network/server errors.

        Waits RESILIENTSIMS_RETRY_FIRST_WAIT_SECONDS before the first retry and doubles each time
        (capped by RESILIENTSIMS_RETRY_MAX_WAIT_SECONDS). The session is reset between attempts so a
        failed login or dropped connection is re-established rather than reused.
        """
        logger = get_dagster_logger()

        def _log_before_sleep(retry_state: RetryCallState) -> None:
            exc = retry_state.outcome.exception() if retry_state.outcome else None
            wait = retry_state.next_action.sleep if retry_state.next_action else 0
            logger.warning(
                f"ResilientSIMS {description} failed on attempt {retry_state.attempt_number}"
                f"/{self.RESILIENTSIMS_RETRY_ATTEMPTS}: {exc}. Retrying in {wait:.0f}s"
            )
            self._reset_session()

        retrying = Retrying(
            retry=retry_if_exception(is_transient_request_error),
            wait=wait_exponential(
                multiplier=self.RESILIENTSIMS_RETRY_FIRST_WAIT_SECONDS,
                min=self.RESILIENTSIMS_RETRY_FIRST_WAIT_SECONDS,
                max=self.RESILIENTSIMS_RETRY_MAX_WAIT_SECONDS,
            ),
            stop=stop_after_attempt(max(1, self.RESILIENTSIMS_RETRY_ATTEMPTS)),
            before_sleep=_log_before_sleep,
            reraise=True,
        )
        return retrying(fn)

    def _authenticate(self) -> None:
        """Authenticate with the ResilientSIMS API"""
        logger = get_dagster_logger()
        if not self.RESILIENTSIMS_USERNAME or not self.RESILIENTSIMS_PASSWORD:
            print("Error: RESILIENTSIMS_USERNAME and RESILIENTSIMS_PASSWORD are required")
            return False
        try:
            # Attempt login/authorization
            auth_url = f"{self.RESILIENTSIMS_SERVER_URL}/admin/login/"
            session = self._session
            # First, get CSRF token from login page
            login_page = session.get(auth_url)
            login_page.raise_for_status()
            # Extract CSRF token from cookies
            csrf_token = session.cookies.get("csrftoken")
            if not csrf_token:
                print("Error: Could not get CSRF token")
                return False
            # Extract token from response (adjust based on actual API response format)
            login_data = {
                "username": self.RESILIENTSIMS_USERNAME,
                "password": self.RESILIENTSIMS_PASSWORD,
                "csrfmiddlewaretoken": csrf_token,
                "next": "/admin/"
            }
            # Set headers for the login request
            headers = {
                "Referer": auth_url,
                "X-CSRFToken": csrf_token,
            }
            response = session.post(auth_url, data=login_data,headers=headers,
                               allow_redirects=False)
            response.raise_for_status()

            if response.status_code in [302, 200] and "sessionid" in self._session.cookies:
                print(f"Successfully logged in as {self.RESILIENTSIMS_USERNAME}")
                # Update session headers for API requests
                session.headers.update({
                    "X-CSRFToken": str(session.cookies.get("csrftoken", "")),
                    "Referer":  f"{self.RESILIENTSIMS_SERVER_URL}{self.RESILIENTSIMS_API_PATH}"
                })
                return True

            elif "access_token" in response:
                self._auth_token = response["access_token"]
                session.headers.update({
                    "Authorization": f"Bearer {self._auth_token}"
                })
            elif "token" in response:
                self._auth_token = response["token"]
                session.headers.update({
                    "Authorization": f"Token {self._auth_token}"
                })
            else:
                # If no explicit token, assume session-based auth worked
                logger.info("Authentication successful (session-based)")

            logger.info("Successfully authenticated with ResilientSIMS API")

        except requests.RequestException as e:
            logger.error(f"Failed to authenticate with ResilientSIMS API: {e}")
            raise

    def list_simulators(self) -> List[Dict[str, Any]]:
        """
        List all available simulators
        GET /api/v1/simulators/
        """
        RESILIENTSIMS_BASE_URL = f"{self.RESILIENTSIMS_SERVER_URL}{self.RESILIENTSIMS_API_PATH}"
        logger = get_dagster_logger()

        def _call():
            session = self._get_session()
            response = session.get(f"{RESILIENTSIMS_BASE_URL}/simulators/")
            response.raise_for_status()
            return response.json()

        try:
            simulators = self._with_retry("list simulators", _call)
            logger.info(f"Retrieved {len(simulators)} simulators")
            return simulators

        except requests.RequestException as e:
            logger.error(f"Failed to list simulators: {e}")
            raise

    def verify_simulator_exists(self, simulator_id: str) -> Optional[Dict[str, Any]]:
        """
        Verify that a simulator with given ID exists.
        Returns the simulator dict if found, or None if not found.
        """
        logger = get_dagster_logger()
        simulators = self.list_simulators()

        for sim in simulators:
            if str(sim.get('id')) == str(simulator_id) or sim.get('pk') == simulator_id:
                name = sim.get('name', simulator_id)
                logger.info(f"Simulator {simulator_id} ({name}) found")
                return sim

        logger.warning(f"Simulator {simulator_id} not found")
        return None

    def create_configuration(self, simulator_pk: str, config_data: Dict[str, Any], asset_key=None) -> Dict[str, Any]:
        """
        Create a configuration for a simulator
        POST /api/v1/simulators/{simulator_pk}/configurations/
        """
        RESILIENTSIMS_BASE_URL = f"{self.RESILIENTSIMS_SERVER_URL}{self.RESILIENTSIMS_API_PATH}"
        logger = get_dagster_logger()
        asset_label = _asset_label(asset_key)
        asset_suffix = f" for asset {asset_label}" if asset_label else ""

        def _call():
            session = self._get_session()
            url = f"{RESILIENTSIMS_BASE_URL}/simulators/{simulator_pk}/configurations/"
            response = session.post(url, json=config_data)
            response.raise_for_status()
            return response.json()

        try:
            configuration = self._with_retry(f"create configuration for simulator {simulator_pk}", _call)
            logger.info(f"Created configuration {configuration.get('id')} for simulator {simulator_pk}{asset_suffix}")
            return configuration

        except requests.RequestException as e:
            logger.error(f"Failed to create configuration for simulator {simulator_pk}{asset_suffix}: {e}")
            raise

    def run_simulator(self, simulator_pk: str, run_data: Optional[Dict[str, Any]] = None, simulator_name: Optional[str] = None, asset_key=None) -> Dict[str, Any]:
        """
        Run a simulator
        POST /api/v1/simulators/{simulator_pk}/runs/
        """
        RESILIENTSIMS_BASE_URL = f"{self.RESILIENTSIMS_SERVER_URL}{self.RESILIENTSIMS_API_PATH}"
        logger = get_dagster_logger()
        if run_data is None:
            run_data = {}
        asset_label = _asset_label(asset_key, run_data)
        asset_suffix = f" for asset {asset_label}" if asset_label else ""

        def _call():
            session = self._get_session()
            url = f"{RESILIENTSIMS_BASE_URL}/simulators/{simulator_pk}/runs/"
            response = session.post(url, json=run_data)
            response.raise_for_status()
            return response.json()

        try:
            # Note: a retry here may start a second run if the first POST reached the server
            # but the response was lost. Transient errors at this stage are rare; accepted.
            run_info = self._with_retry(f"start simulator {simulator_pk}", _call)
            run_id = run_info.get('id')
            name_label = f" ({simulator_name})" if simulator_name else ""
            logger.info(f"Started simulator {simulator_pk}{name_label}{asset_suffix} run with ID {run_id}")
            return run_info

        except requests.RequestException as e:
            logger.error(f"Failed to run simulator {simulator_pk}{asset_suffix}: {e}")
            raise

    def get_run_status(self, simulator_pk: str, run_id: str) -> Dict[str, Any]:
        """
        Get the status of a simulator run
        GET /api/v1/simulators/{simulator_pk}/runs/{id}/status/
        """
        RESILIENTSIMS_BASE_URL = f"{self.RESILIENTSIMS_SERVER_URL}{self.RESILIENTSIMS_API_PATH}"
        logger = get_dagster_logger()

        def _call():
            session = self._get_session()
            url = f"{RESILIENTSIMS_BASE_URL}/simulators/{simulator_pk}/runs/{run_id}/status/"
            response = session.get(url)
            response.raise_for_status()
            return response.json()

        try:
            status_info = self._with_retry(f"get status for run {run_id}", _call)
            task_status = status_info.get('task_status')
            logger.debug(f"Simulator {simulator_pk} run {run_id} status: {task_status}")
            return status_info

        except requests.RequestException as e:
            logger.error(f"Failed to get status for simulator {simulator_pk} run {run_id}: {e}")
            raise

    def monitor_run_until_completion(
        self,
        simulator_pk: str,
        run_id: str,
        check_interval: int = 30,
        max_wait_time: int = 3600,
        slack_resource=None,
        asset_key=None
    ) -> Dict[str, Any]:
        """
        Monitor a simulator run until completion and optionally send Slack notification

        Args:
            simulator_pk: Simulator primary key
            run_id: Run ID to monitor
            check_interval: Seconds between status checks (default: 30)
            max_wait_time: Maximum time to wait in seconds (default: 3600 = 1 hour)
            slack_resource: Optional Slack resource for notifications
            asset_key: Optional asset key (AssetKey or str) included in logs and notifications

        Returns:
            Final status information
        """

        logger = get_dagster_logger()
        start_time = time.time()
        asset_label = _asset_label(asset_key)
        asset_suffix = f" for asset {asset_label}" if asset_label else ""
        asset_line = f"Asset: {asset_label}\n" if asset_label else ""

        logger.info(f"Monitoring simulator {simulator_pk} run {run_id}{asset_suffix} until completion")

        while True:
            try:
                status_info = self.get_run_status(simulator_pk, run_id)
                task_status = status_info.get('task_status')

                if task_status == 'SUCCESS':
                    logger.info(f"Simulator {simulator_pk} run {run_id}{asset_suffix} completed successfully")

                    # Send Slack notification if resource provided
                    if slack_resource:
                        try:
                            message = f"""
✅ Simulator Run Completed
{asset_line}Simulator: {simulator_pk}
Run ID: {run_id}
Status: {task_status}
Duration: {time.time() - start_time:.0f} seconds
                            """
                            slack_resource.get_client().chat_postMessage(channel=SLACK_CHANNEL,
                                                        text=message)
                        except Exception as e:
                            logger.warning(f"Failed to send Slack notification: {e}")

                    return status_info

                elif task_status in ['FAILED', 'REVOKED', 'RETRY', 'FAILURE']:
                    error_msg = f"Simulator {simulator_pk} run {run_id}{asset_suffix} failed with status: {task_status}"
                    logger.error(error_msg)

                    # Send Slack notification if resource provided
                    if slack_resource:
                        try:
                            message = f"""
❌ Simulator Run Failed
{asset_line}Simulator: {simulator_pk}
Run ID: {run_id}
Status: {task_status}
Duration: {time.time() - start_time:.0f} seconds
                            """
                            slack_resource.get_client().chat_postMessage(channel=SLACK_CHANNEL,
                                                        text=message)
                        except Exception as e:
                            logger.warning(f"Failed to send Slack notification: {e}")

                    raise RuntimeError(error_msg)

                elif task_status in ['PENDING', 'STARTED', 'RUNNING', 'PROGRESS']:
                    # Check if we've exceeded maximum wait time
                    if time.time() - start_time > max_wait_time:
                        error_msg = f"Simulator {simulator_pk} run {run_id}{asset_suffix} exceeded maximum wait time of {max_wait_time} seconds"
                        logger.error(error_msg)
                        raise TimeoutError(error_msg)

                    logger.info(f"Simulator {simulator_pk} run {run_id}{asset_suffix} still running (status: {task_status})")
                    time.sleep(check_interval)

                else:
                    logger.warning(f"Unknown status for simulator {simulator_pk} run {run_id}: {task_status}")
                    time.sleep(check_interval)

            except (requests.RequestException, RuntimeError, TimeoutError):
                raise
            except Exception as e:
                logger.error(f"Unexpected error monitoring run: {e}")
                time.sleep(check_interval)

    def run_simulator_workflow(
        self,
        simulator_pk: str,
        config_data: Optional[Dict[str, Any]] = None,
        run_data: Optional[Dict[str, Any]] = None,
        slack_resource=None,
        monitor: bool = True,
        asset_key=None,
    ) -> Dict[str, Any]:
        """
        Complete workflow: verify simulator, optionally create config, run, and monitor

        Args:
            simulator_pk: Simulator primary key
            config_data: Optional configuration data to create before running
            run_data: Optional data for the run
            slack_resource: Optional Slack resource for notifications
            monitor: Whether to monitor until completion (default: True)
            asset_key: Optional asset key (AssetKey or str) identifying the calling asset

        Returns:
            Dictionary with run information and final status
        """
        logger = get_dagster_logger()
        workflow_start = time.time()
        started_at = datetime.now(timezone.utc)

        # Step 1: Verify simulator exists
        simulator = self.verify_simulator_exists(simulator_pk)
        if simulator is None:
            raise ValueError(f"Simulator {simulator_pk} does not exist")
        simulator_name = simulator.get('name', simulator_pk)
        asset_label = _asset_label(asset_key, run_data)

        # Step 2: Create configuration if provided
        config_info = None
        if config_data:
            config_info = self.create_configuration(simulator_pk, config_data, asset_key=asset_label)
            logger.info(f"Created configuration: {config_info.get('id')}")

        # Step 3: Run simulator
        asset_line = f"        Asset: {asset_label}\n" if asset_label else ""
        message=f"""
        🆕 Simulator Run Starting
        Simulator: {simulator_pk} ({simulator_name})
{asset_line}        """
        slack_resource.get_client().chat_postMessage(channel=SLACK_CHANNEL,
                                                     text=message)
        run_info = self.run_simulator(simulator_pk, run_data, simulator_name=simulator_name, asset_key=asset_label)
        run_id = run_info.get('id')

        # Step 4: Monitor if requested
        final_status = None
        if monitor:
            final_status = self.monitor_run_until_completion(
                simulator_pk, run_id, slack_resource=slack_resource, asset_key=asset_label
            )

        duration = time.time() - workflow_start
        logger.info(f"Simulator {simulator_pk} run {run_id} workflow finished in {duration:.0f}s")
        return {
            "simulator_pk": simulator_pk,
            "simulator_name": simulator_name,
            "asset_key": asset_label,
            "config_info": config_info,
            "run_info": run_info,
            "final_status": final_status,
            "started_at": started_at.isoformat(),
            "duration_seconds": round(duration, 1),
        }
