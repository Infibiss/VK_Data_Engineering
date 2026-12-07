#!/usr/bin/env python3
"""Package the HW6 Silver/Gold Iceberg tables and restore them at a new path.

Examples (from HW6):
    .venv/bin/python scripts/archive_tables.py pack
    .venv/bin/python scripts/archive_tables.py restore --destination /tmp/hw6-review

The restored SQLite catalog is named ``hw6``. Original metadata and data files
are never edited. Parquet files remain byte-for-byte identical during restore.
"""

import argparse
import hashlib
import json
from pathlib import Path, PurePosixPath
import shutil
import sqlite3
import stat
import tempfile
from urllib.parse import unquote, urlsplit
from zipfile import ZIP_DEFLATED, ZipFile


HW6 = Path(__file__).resolve().parents[1]
TABLES = (("silver", "vacancies"), ("gold", "skill_stacks"))
FORMAT = "hw6-iceberg-tables-v1"


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8"))


def write_json(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def digest(path):
    hasher = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            hasher.update(chunk)
    return hasher.hexdigest()


def table_tip(table_dir):
    metadata_dir = table_dir / "metadata"
    hint = metadata_dir / "version-hint.text"
    if not hint.is_file():
        raise ValueError(f"HadoopCatalog version hint is missing: {hint}")
    version = int(hint.read_text(encoding="utf-8").strip())
    metadata = metadata_dir / f"v{version}.metadata.json"
    if not metadata.is_file():
        raise ValueError(f"Current table metadata is missing: {metadata}")
    return version, metadata


def pack(args):
    warehouse = args.warehouse.resolve(strict=True)
    catalog = args.catalog.resolve(strict=True)
    output = args.output.resolve()
    if output.exists():
        raise ValueError(f"Archive already exists: {output}")
    output.parent.mkdir(parents=True, exist_ok=True)
    package = {"format": FORMAT, "source_warehouse": str(warehouse), "catalog_name": "hw6",
               "tables": [], "files": {}}
    sources = {}
    for namespace, name in TABLES:
        table_dir = warehouse / namespace / name
        version, metadata = table_tip(table_dir)
        current = read_json(metadata)
        package["tables"].append({"identifier": [namespace, name], "version": version,
                                  "metadata": "warehouse/" + metadata.relative_to(warehouse).as_posix(),
                                  "table_uuid": current["table-uuid"],
                                  "snapshots": [s["snapshot-id"] for s in current.get("snapshots", [])],
                                  "refs": current.get("refs", {})})
        for path in sorted(table_dir.rglob("*")):
            if path.is_symlink():
                raise ValueError(f"Symbolic links are not supported: {path}")
            if path.is_file() and not path.name.endswith(".crc"):
                sources["warehouse/" + path.relative_to(warehouse).as_posix()] = path
    with tempfile.TemporaryDirectory(prefix="hw6-catalog-") as temporary:
        backup = Path(temporary) / "catalog.db"
        with sqlite3.connect(catalog.as_uri() + "?mode=ro", uri=True) as original:
            with sqlite3.connect(backup) as copied:
                original.backup(copied)
        sources["catalog.db"] = backup
        for name, path in sources.items():
            package["files"][name] = {"size": path.stat().st_size, "sha256": digest(path)}
        temporary_zip = output.with_suffix(output.suffix + ".partial")
        try:
            with ZipFile(temporary_zip, "x", compression=ZIP_DEFLATED, compresslevel=6) as archive:
                archive.writestr("package.json", json.dumps(package, ensure_ascii=False, indent=2) + "\n")
                for name, path in sources.items():
                    archive.write(path, name)
            temporary_zip.rename(output)
        except BaseException:
            temporary_zip.unlink(missing_ok=True)
            raise
    print(json.dumps({"archive": str(output), "bytes": output.stat().st_size,
                      "tables": [".".join(t["identifier"]) for t in package["tables"]]}, indent=2))


def safe_member(name):
    path = PurePosixPath(name)
    if not name or "\\" in name or path.is_absolute() or any(p in ("", ".", "..") for p in name.split("/")):
        raise ValueError(f"Unsafe ZIP member: {name!r}")
    return path


def unpack(archive_path, destination):
    with ZipFile(archive_path) as archive:
        infos = archive.infolist()
        if len({i.filename for i in infos}) != len(infos):
            raise ValueError("Duplicate ZIP members")
        for info in infos:
            safe_member(info.filename)
            mode = info.external_attr >> 16
            if info.is_dir() or stat.S_ISLNK(mode) or (stat.S_IFMT(mode) not in (0, stat.S_IFREG)):
                raise ValueError(f"Only regular ZIP files are supported: {info.filename}")
        if archive.getinfo("package.json").file_size > 16 * 1024 * 1024:
            raise ValueError("Package description is too large")
        package = json.loads(archive.read("package.json"))
        if package.get("format") != FORMAT or package.get("catalog_name") != "hw6":
            raise ValueError("Unsupported archive format")
        expected_tables = [list(t) for t in TABLES]
        if [t["identifier"] for t in package["tables"]] != expected_tables:
            raise ValueError("Archive must contain the HW6 Silver and Gold tables")
        for entry in package["tables"]:
            namespace, name = entry["identifier"]
            version = entry["version"]
            if not isinstance(version, int) or version < 1:
                raise ValueError("Invalid table version")
            metadata = f"warehouse/{namespace}/{name}/metadata/v{version}.metadata.json"
            if entry["metadata"] != metadata or metadata not in package["files"]:
                raise ValueError("Invalid metadata location in package")
        if "catalog.db" not in package["files"]:
            raise ValueError("The package must contain catalog.db")
        expected = set(package["files"]) | {"package.json"}
        if {i.filename for i in infos} != expected:
            raise ValueError("ZIP contents do not match package.json")
        allowed_prefixes = tuple("warehouse/" + "/".join(t) + "/" for t in TABLES)
        for name, details in package["files"].items():
            safe_member(name)
            if name != "catalog.db" and not name.startswith(allowed_prefixes):
                raise ValueError(f"Unexpected package file: {name}")
            info = archive.getinfo(name)
            if info.file_size != details["size"]:
                raise ValueError(f"Incorrect file size: {name}")
            target = destination.joinpath(*PurePosixPath(name).parts)
            target.parent.mkdir(parents=True, exist_ok=True)
            with archive.open(info) as source, target.open("xb") as output:
                shutil.copyfileobj(source, output, length=1024 * 1024)
            if digest(target) != details["sha256"]:
                raise ValueError(f"Checksum mismatch: {name}")
        write_json(destination / "package.json", package)
    return package


def relocate(value, original, warehouse):
    """Rewrite local paths recursively, including old metadata logs and tag refs."""
    if isinstance(value, dict):
        return {key: relocate(item, original, warehouse) for key, item in value.items()}
    if isinstance(value, list):
        return [relocate(item, original, warehouse) for item in value]
    if not isinstance(value, str):
        return value
    parsed = urlsplit(value)
    is_uri = parsed.scheme == "file"
    path = unquote(parsed.path) if is_uri else value
    if path == original or path.startswith(original + "/"):
        target = warehouse / path[len(original):].lstrip("/")
        # PyIceberg's local Arrow I/O treats %3D literally in partition paths.
        return "file://" + str(target) if is_uri else str(target)
    return value


def local_file(location):
    parsed = urlsplit(location)
    if parsed.scheme and parsed.scheme != "file":
        raise ValueError(f"Expected a local Iceberg path: {location}")
    if parsed.netloc not in ("", "localhost"):
        raise ValueError(f"Unsupported file URI host: {location}")
    return Path(unquote(parsed.path)) if parsed.scheme else Path(location)


def rewrite_avro(path, original, warehouse, manifest_list=False):
    import fastavro

    with path.open("rb") as stream:
        reader = fastavro.reader(stream)
        schema = reader.writer_schema
        codec = reader.codec
        metadata = {k: v for k, v in reader.metadata.items() if k not in ("avro.schema", "avro.codec")}
        records = [relocate(record, original, warehouse) for record in reader]
    if manifest_list:
        for record in records:
            manifest = local_file(record["manifest_path"])
            if not manifest.is_relative_to(warehouse) or not manifest.is_file():
                raise ValueError(f"Missing restored manifest: {manifest}")
            record["manifest_length"] = manifest.stat().st_size
    temporary = path.with_suffix(path.suffix + ".rewriting")
    with temporary.open("wb") as stream:
        fastavro.writer(stream, schema, records, codec=codec, metadata=metadata)
    temporary.replace(path)


def rewrite_metadata(package, destination):
    import fastavro

    warehouse = destination / "warehouse"
    original = package["source_warehouse"].rstrip("/")
    if not Path(original).is_absolute():
        raise ValueError("Invalid source warehouse in package")
    manifests, lists = [], []
    for path in sorted(warehouse.rglob("*.avro")):
        with path.open("rb") as stream:
            schema = fastavro.reader(stream).writer_schema
        fields = {field["name"] for field in schema["fields"]}
        (lists if "manifest_path" in fields else manifests).append(path)
    for path in manifests:
        rewrite_avro(path, original, warehouse)
    for path in lists:
        rewrite_avro(path, original, warehouse, manifest_list=True)
    for path in warehouse.rglob("*.json"):
        write_json(path, relocate(read_json(path), original, warehouse))


def register_and_verify(package, destination):
    from pyiceberg.catalog.sql import SqlCatalog

    database = destination / "catalog.db"
    database.unlink()
    catalog = SqlCatalog("hw6", uri="sqlite:///" + str(database), warehouse="file://" + str(destination / "warehouse"))
    report = {"warehouse": str(destination / "warehouse"), "catalog": str(database), "tables": {}}
    for entry in package["tables"]:
        namespace, name = entry["identifier"]
        metadata = destination / entry["metadata"]
        table_dir = destination / "warehouse" / namespace / name
        version, tip = table_tip(table_dir)
        if version != entry["version"] or tip != metadata:
            raise ValueError(f"Version hint does not match package: {namespace}.{name}")
        catalog.create_namespace(namespace)
        table = catalog.register_table((namespace, name), "file://" + str(metadata))
        if str(table.metadata.table_uuid) != entry["table_uuid"]:
            raise ValueError(f"Table UUID changed: {namespace}.{name}")
        snapshot_ids = [snapshot.snapshot_id for snapshot in table.snapshots()]
        if snapshot_ids != entry["snapshots"]:
            raise ValueError(f"Snapshot history changed: {namespace}.{name}")
        refs = {key: value.model_dump(by_alias=True, exclude_none=True) for key, value in table.refs().items()}
        if refs != entry["refs"]:
            raise ValueError(f"Snapshot references changed: {namespace}.{name}")
        snapshots = []
        median_versions = {}
        for snapshot in table.snapshots():
            data = table.scan(snapshot_id=snapshot.snapshot_id).to_arrow()
            summary = {"snapshot_id": snapshot.snapshot_id, "rows": data.num_rows}
            if "median_salary" in data.column_names:
                summary["non_null_medians"] = data.num_rows - data["median_salary"].null_count
                median_versions[snapshot.snapshot_id] = {
                    tuple(row["skills"]): row["median_salary"]
                    for row in data.select(["skills", "median_salary"]).to_pylist()
                }
            snapshots.append(summary)
        tags = {}
        for tag, reference in table.refs().items():
            if str(reference.snapshot_ref_type) == "tag":
                tags[tag] = {"snapshot_id": reference.snapshot_id,
                             "rows": table.scan(snapshot_id=reference.snapshot_id).to_arrow().num_rows}
        details = {"version": version, "snapshots": snapshots, "refs": refs, "tags": tags,
                   "partition_count": table.inspect.partitions().num_rows}
        if "hw3" in tags and median_versions:
            old = median_versions[tags["hw3"]["snapshot_id"]]
            new = median_versions[table.current_snapshot().snapshot_id]
            details["changed_medians_since_hw3"] = sum(
                old.get(key) != new.get(key) for key in old.keys() | new.keys())
        report["tables"][namespace + "." + name] = details
    catalog.close()
    return report


def restore(args):
    try:
        import fastavro  # noqa: F401
    except ImportError as error:
        raise RuntimeError("Restore requires fastavro; install the HW6 requirements") from error
    destination = args.destination.absolute()
    if destination.is_symlink():
        raise ValueError("The destination must not be a symbolic link")
    destination = destination.resolve()
    if destination.exists() and (not destination.is_dir() or any(destination.iterdir())):
        raise ValueError(f"Restore requires an empty directory: {destination}")
    destination.mkdir(parents=True, exist_ok=True)
    package = unpack(args.archive, destination)
    rewrite_metadata(package, destination)
    report = register_and_verify(package, destination)
    write_json(destination / "restore-report.json", report)
    print(json.dumps(report, ensure_ascii=False, indent=2))


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    packing = commands.add_parser("pack", help="Create a new archive without changing source tables")
    packing.add_argument("--warehouse", type=Path, default=HW6 / ".runtime/warehouse")
    packing.add_argument("--catalog", type=Path, default=HW6 / ".runtime/catalog.db")
    packing.add_argument("--output", type=Path, default=HW6 / "tables.zip")
    packing.set_defaults(function=pack)
    restoring = commands.add_parser("restore", help="Restore into an empty directory and scan every snapshot")
    restoring.add_argument("--archive", type=Path, default=HW6 / "tables.zip")
    restoring.add_argument("--destination", type=Path, required=True)
    restoring.set_defaults(function=restore)
    args = parser.parse_args()
    try:
        args.function(args)
    except (ValueError, OSError, RuntimeError) as error:
        parser.exit(1, f"Error: {error}\n")


if __name__ == "__main__":
    main()
