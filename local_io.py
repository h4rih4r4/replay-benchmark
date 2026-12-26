"""Bounded file access under this project directory."""

import json
from pathlib import Path, PureWindowsPath
import re
import stat


ROOT = Path(__file__).resolve().parent
MAX_INPUT_BYTES = 64 * 1024
COMPONENT = re.compile(r"[A-Za-z0-9_-][A-Za-z0-9_.-]{0,95}")


def local_path(name, *, output=False):
    # Accept either separator on Windows or POSIX. Reject drives, ADS, and traversal.
    parts = name.replace("\\", "/").split("/")
    if any(
        not COMPONENT.fullmatch(part) or part.endswith(".")
        or PureWindowsPath(part).is_reserved()
        for part in parts
    ):
        raise ValueError("use a project-relative path with ordinary file names")
    path = ROOT
    for index, part in enumerate(parts):
        path = path / part
        if output and index == len(parts) - 1:
            if path.suffix != ".json":
                raise ValueError("output path must end in .json")
            return path
        info = path.lstat()
        if stat.S_ISLNK(info.st_mode) or (
            getattr(info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT
        ):
            raise ValueError("linked paths are prohibited")
        if index < len(parts) - 1 and not stat.S_ISDIR(info.st_mode):
            raise ValueError("path parent must be a directory")
        if index == len(parts) - 1 and not stat.S_ISREG(info.st_mode):
            raise ValueError("input must be a regular file")
    return path


def read_input(name):
    with local_path(name).open("rb") as stream:
        data = stream.read(MAX_INPUT_BYTES + 1)
    if len(data) > MAX_INPUT_BYTES:
        raise ValueError(f"input exceeds {MAX_INPUT_BYTES} bytes")
    return data


def unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON member")
        result[key] = value
    return result


def reject_constant(_value):
    raise ValueError("nonstandard JSON constant")


def load_json(data):
    return json.loads(
        data.decode("utf-8"), object_pairs_hook=unique_object, parse_constant=reject_constant
    )


def write_new_json(name, document):
    data = (json.dumps(document, indent=2, sort_keys=True, allow_nan=False) + "\n").encode("utf-8")
    with local_path(name, output=True).open("xb") as stream:
        stream.write(data)
