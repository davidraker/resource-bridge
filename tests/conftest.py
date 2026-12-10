"""The interoperability service's matrix plugin (``tests/test_e2e_matrix.py``), when the service is installed: it
gevent-patches the session as an agent's process is patched and resets the protocol proxy managers after each module."""
import importlib.util

pytest_plugins = ['interoperability.testing.plugin'] if importlib.util.find_spec('interoperability') else []
