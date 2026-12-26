from importlib.metadata import version

# Backward compatibility with versions prior to 0.1.7
from .connection import Connection
from .connection import Connection as Conn
from .multipart_upload import MultipartUpload
from .pool import Pool

__title__ = "minis3"
__version__ = version("minis3")
__author__ = "Pattapong Jantarach"
__license__ = "MIT"
__all__ = ["Connection", "Conn", "Pool", "MultipartUpload"]
