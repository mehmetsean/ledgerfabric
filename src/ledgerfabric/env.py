import re
import subprocess
from importlib.metadata import version

PINS = {
    "pyspark": "4.1.0",
    "delta-spark": "4.1.0",
    "sqlglot": "30.35.0",
    "duckdb": "2.0.1",
    "py4j": "0.10.9.9",
}
JDK_MAJOR = 21
PYTHON_MINOR = (3, 13)

VERSION_LINE = re.compile(r'version "(\d+)(?:\.(\d+))?')


def installed_versions() -> dict[str, str]:
    return {name: version(name) for name in PINS}


def parse_jdk_major(java_version_output: str) -> int:
    match = VERSION_LINE.search(java_version_output)
    if match is None:
        raise ValueError("no java version found in output")
    first, second = match.group(1), match.group(2)
    if first == "1" and second is not None and 2 <= int(second) <= 8:
        return int(second)
    return int(first)


def jdk_major() -> int:
    try:
        out = subprocess.run(
            ["java", "-version"], capture_output=True, text=True, check=True
        )
    except FileNotFoundError as error:
        raise RuntimeError("java was not found on PATH") from error
    except subprocess.CalledProcessError as error:
        raise RuntimeError("java -version failed") from error
    return parse_jdk_major(out.stderr)
