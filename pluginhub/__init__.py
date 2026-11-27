"""Plugin Hub: a hosted plugin-registry / environment-planning service.

The service never executes plugins.  It only stores immutable plugin release
declarations (name + monotonically increasing integer version + version-range
dependencies), withdrawal state, and per-environment resolved manifests.
"""

__all__ = ["__version__"]

__version__ = "1.0.0"
