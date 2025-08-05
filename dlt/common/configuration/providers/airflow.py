import io
import contextlib
from typing import Set, Optional
from time import time

from dlt.common import logger
from .vault import VaultDocProvider


class AirflowSecretsTomlProvider(VaultDocProvider):
    def __init__(
        self,
        only_secrets: bool = False,
        only_toml_fragments: bool = False,
        list_secrets: bool = False,
    ) -> None:
        super().__init__(only_secrets, only_toml_fragments, list_secrets)
        # Cache for 404 responses to avoid repeated API calls for non-existent variables
        self._negative_cache: Dict[str, float] = {}
        self._cache_ttl = 300  # 5 minutes TTL for negative cache

    @property
    def name(self) -> str:
        return "Airflow Secrets TOML Provider"

    def _look_vault(self, full_key: str, hint: type) -> Optional[str]:
        """Get Airflow Variable with given `full_key`, return None if not found"""
        from airflow.models import Variable
        
        # Check negative cache first to avoid repeated API calls for non-existent variables
        current_time = time()
        if full_key in self._negative_cache:
            if current_time - self._negative_cache[full_key] < self._cache_ttl:
                return None
            else:
                # Remove expired entry
                del self._negative_cache[full_key]
        
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            result = Variable.get(full_key, default_var=None)
            
            # Cache negative results to avoid repeated API calls
            if result is None:
                self._negative_cache[full_key] = current_time
                return None
            
            return str(result) if result is not None else None

    def _list_vault(self) -> Set[str]:
        """Lists all available variables in Airflow
        
        In Airflow 3.0+, direct database access has been removed, so we cannot
        efficiently list all variables. This method now returns an empty set
        and relies on negative caching to avoid repeated API calls.

        Returns:
            Set[str]: A set of available variable names in Airflow (empty in 3.0+)
        """
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            try:
                # Try to use the legacy method for Airflow < 3.0
                from airflow.models import Variable
                if hasattr(Variable, 'get_session'):
                    session = Variable.get_session()
                    return {var.key for var in session.query(Variable.key).all()}
                else:
                    # Airflow 3.0+ - direct database access removed
                    return set()
            except Exception:
                return set()

    def clear_lookup_cache(self) -> None:
        """Override parent method to also clear negative cache"""
        super().clear_lookup_cache()
        self._negative_cache.clear()
    


    @property
    def supports_secrets(self) -> bool:
        return True
