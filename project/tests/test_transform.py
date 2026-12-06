import dataclasses
import shutil

import duckdb
import pytest

from src.export import export_parquet
from src.load import connect_db, load_run
from src.transform import (
    MART_TABLES,
    TransformError,
    build_star_schema,
    main as transform_main,
)
from tests.helpers import pause_free_cfg


@pytest.fixture
def exported_fixture_env(tmp_path):
    """Load the committed sanitized fixture and export cleaned Parquet partitions."""
    c = pause_free_cfg()
    cfg = dataclasses.replace(
        c,
        storage=dataclasses.replace(
            c.storage,
            processed_dir=tmp_path / "processed",
            warehouse_path=tmp_path / "warehouse" / "test.duckdb",
        ),
    )
    fixture_dir = cfg.project_root / "tests" / "fixtures" / "sample_run"
    load_run(fixture_dir, cfg)
    export_parquet(cfg, run_dir=fixture_dir)
    return cfg


def test_build_star_schema_populates_dimensions_and_facts(exported_fixture_env):
    cfg = exported_fixture_env
    summary = build_star_schema(cfg)

    assert summary.passed is True
    # sample_run has 2 repos with commits (fastapi, ruff), 3 dates, 5 extensions, 5 file changes
    assert summary.table_counts == {
        "dim_repository": 2,
        "dim_date": 3,
        "dim_file_type": 5,
        "fact_file_change": 5,
    }

    conn = connect_db(cfg.storage.warehouse_path, read_only=True)
    try:
        # Verify exact Figure 1 schemas
        assert [r[0] for r in conn.execute("DESCRIBE dim_repository").fetchall()] == [
            "repository_id",
            "repository_name",
            "primary_language",
        ]
        assert [r[0] for r in conn.execute("DESCRIBE dim_date").fetchall()] == [
            "date_id",
            "full_date",
            "year",
            "month",
            "day",
        ]
        assert [r[0] for r in conn.execute("DESCRIBE dim_file_type").fetchall()] == [
            "file_type_id",
            "extension",
            "file_category",
        ]
        assert conn.execute(
            "SELECT extension, file_category FROM dim_file_type ORDER BY extension"
        ).fetchall() == [
            ("md", "documentation"),
            ("none", "other"),
            ("png", "other"),
            ("py", "source_code"),
            ("rs", "source_code"),
        ]
        assert [r[0] for r in conn.execute("DESCRIBE fact_file_change").fetchall()] == [
            "repository_id",
            "date_id",
            "file_type_id",
            "commit_sha",
            "filename",
            "change_status",
            "additions",
            "deletions",
            "changes",
            "patch_available",
        ]

        # Verify joined analytical result matches expected fixture rows
        joined = conn.execute(
            """
            SELECT r.repository_name, d.date_id, ft.extension, f.filename, f.patch_available
            FROM fact_file_change f
            JOIN dim_repository r ON f.repository_id = r.repository_id
            JOIN dim_date d ON f.date_id = d.date_id
            JOIN dim_file_type ft ON f.file_type_id = ft.file_type_id
            ORDER BY r.repository_name, f.filename
            """
        ).fetchall()
        assert joined == [
            ("astral-sh/ruff", 20261204, "md", "README.md", False),
            ("astral-sh/ruff", 20261204, "rs", "crates/ruff_linter/src/rules.rs", True),
            ("fastapi/fastapi", 20261205, "none", "Dockerfile", True),
            ("fastapi/fastapi", 20261203, "png", "docs/assets/diagram.png", False),
            ("fastapi/fastapi", 20261203, "py", "fastapi/routing.py", True),
        ]
    finally:
        conn.close()


def test_rebuild_star_schema_is_idempotent(exported_fixture_env):
    cfg = exported_fixture_env
    first = build_star_schema(cfg)

    conn = connect_db(cfg.storage.warehouse_path, read_only=True)
    snap_first = {
        t: conn.execute(f"SELECT * FROM {t}").fetchall() for t in MART_TABLES
    }
    conn.close()

    second = build_star_schema(cfg)
    assert first.table_counts == second.table_counts

    conn = connect_db(cfg.storage.warehouse_path, read_only=True)
    snap_second = {
        t: conn.execute(f"SELECT * FROM {t}").fetchall() for t in MART_TABLES
    }
    conn.close()
    assert snap_first == snap_second


def test_transform_blocks_on_incomplete_parquet_partitions(exported_fixture_env):
    cfg = exported_fixture_env
    # Build once so we can also confirm existing marts are preserved on failure
    first = build_star_schema(cfg)
    assert first.table_counts["fact_file_change"] == 5

    # Remove file_changes partition to simulate an incomplete / inconsistent export
    shutil.rmtree(cfg.storage.processed_dir / "file_changes" / "commit_month=2026-12")

    with pytest.raises(TransformError, match="Pre-transform Parquet validation FAILED"):
        build_star_schema(cfg)

    # CLI exits non-zero and existing marts remain untouched
    rc = transform_main(
        [
            "--db",
            str(cfg.storage.warehouse_path),
            "--processed-dir",
            str(cfg.storage.processed_dir),
        ]
    )
    assert rc == 1

    conn = connect_db(cfg.storage.warehouse_path, read_only=True)
    assert conn.execute("SELECT COUNT(*) FROM fact_file_change").fetchone()[0] == 5
    conn.close()


def test_transform_blocks_on_forbidden_parquet_column(exported_fixture_env):
    cfg = exported_fixture_env
    bad_pq = (
        cfg.storage.processed_dir
        / "file_changes"
        / "commit_month=2026-12"
        / "data.parquet"
    )
    # Overwrite Parquet file with a forbidden 'patch' column
    tmp_conn = duckdb.connect()
    tmp_conn.execute(
        f"COPY (SELECT *, '@@ secret @@' AS patch FROM read_parquet('{bad_pq.as_posix()}')) "
        f"TO '{bad_pq.as_posix()}' (FORMAT PARQUET)"
    )
    tmp_conn.close()

    with pytest.raises(TransformError, match="Pre-transform Parquet validation FAILED"):
        build_star_schema(cfg)


def test_transform_blocks_when_parquet_missing(tmp_path):
    c = pause_free_cfg()
    cfg = dataclasses.replace(
        c,
        storage=dataclasses.replace(
            c.storage,
            processed_dir=tmp_path / "empty_processed",
            warehouse_path=tmp_path / "warehouse" / "empty.duckdb",
        ),
    )
    with pytest.raises(TransformError, match="Pre-transform Parquet validation FAILED"):
        build_star_schema(cfg)


def test_file_category_mapping_covers_all_categories():
    """Verify deterministic SQL extension->file_category mapping covers every category."""
    cfg = pause_free_cfg()
    build_sql = (cfg.project_root / "sql" / "marts" / "build_star_schema.sql").read_text(
        encoding="utf-8"
    )
    validate_sql = (cfg.project_root / "sql" / "marts" / "validate_marts.sql").read_text(
        encoding="utf-8"
    )

    samples = [
        ("a.snap", "snap", "test_snapshot"),
        ("README.md", "md", "documentation"),
        ("docs.rst", "rst", "documentation"),
        ("notes.txt", "txt", "documentation"),
        ("app.py", "py", "source_code"),
        ("lib.rs", "rs", "source_code"),
        ("ci.yml", "yml", "configuration"),
        ("Cargo.toml", "toml", "configuration"),
        ("uv.lock", "lock", "dependency_lock"),
        ("package-lock.json", "json", "other"),
        ("Dockerfile", "none", "other"),
        ("logo.png", "png", "other"),
    ]

    conn = duckdb.connect(":memory:")
    try:
        conn.execute(
            """
            CREATE TEMP VIEW cleaned_commits AS
            SELECT
                'owner/repo' AS repository,
                'Python' AS primary_language,
                DATE '2026-12-05' AS commit_date
            """
        )
        values_sql = ",\n".join(
            f"('owner/repo', '1111111111111111111111111111111111111111', DATE '2026-12-05', "
            f"'{fname}', '{ext}', 'modified', 1, 0, 1, TRUE)"
            for fname, ext, _ in samples
        )
        conn.execute(
            f"""
            CREATE TEMP VIEW cleaned_file_changes AS
            SELECT * FROM (VALUES
                {values_sql}
            ) AS t(
                repository, commit_sha, commit_date, filename, file_extension,
                status, additions, deletions, changes, patch_available
            )
            """
        )
        conn.execute(build_sql)

        actual = dict(
            conn.execute("SELECT extension, file_category FROM dim_file_type").fetchall()
        )
        expected = {ext: cat for _, ext, cat in samples}
        assert actual == expected

        violations = conn.execute(validate_sql).fetchall()
        assert all(v[2] == 0 for v in violations)
    finally:
        conn.close()
