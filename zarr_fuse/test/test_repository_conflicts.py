import copy

import icechunk as ic
import numpy as np
import polars as pl
import pytest

import zarr_fuse as zf

T0 = np.datetime64("2026-01-01T00:00", "s")
STEP = np.timedelta64(30, "m")
NODE = {
    # The first write has the chunk size, so the chunks are (4, 2) also where the schema chunk_size is not applied.
    "COORDS": {
        "date_time": {"unit": {"tick": "s", "tz": "UTC"}, "step_limits": [30, 30, "minute"], "chunk_size": 4},
        "borehole": {"type": "str[8]", "sorted": False, "chunk_size": 2},
    },
    "VARS": {"temp": {"unit": "", "type": "float64", "coords": ["date_time", "borehole"]}},
}


def _schema(store_url, version="1.0", *extra) -> dict:
    schema = {
        "ATTRS": {"STORE_URL": str(store_url), "SCHEMA_FAMILY": "wells", "SCHEMA_VERSION": version},
        "wells": copy.deepcopy(NODE),
        "meteo": copy.deepcopy(NODE),
    }
    schema.update({name: copy.deepcopy(NODE) for name in extra})
    return schema


def _rows(times, boreholes=("b1", "b2"), value=0.0) -> pl.DataFrame:
    """Rows of the 30 minute time indices and the boreholes, temp = value + 10 * time + borehole index."""
    return pl.DataFrame({
        "date_time": [f"{T0 + t * STEP}+00:00" for t in times for _ in boreholes],
        "borehole": [b for _ in times for b in boreholes],
        "temp": [value + 10.0 * t + i for t in times for i, _ in enumerate(boreholes)],
    })


def _cells(root, node="wells") -> dict:
    """{(time index, borehole): temp} of the node, without NaN cells."""
    ds = root[node].dataset
    times = (ds["date_time"].values - T0) // STEP
    return {
        (int(t), str(b)): float(v)
        for t, row in zip(times, ds["temp"].values)
        for b, v in zip(ds["borehole"].values, row)
        if v == v
    }


def _cells_of(rows: pl.DataFrame) -> dict:
    return {
        (int((np.datetime64(t[:16], "s") - T0) // STEP), b): v
        for t, b, v in rows.select("date_time", "borehole", "temp").iter_rows()
    }


def _base(store_url, *extra) -> zf.ZFRepository:
    """Repository with t0..t7 x b1, b2 in both nodes, two time chunks."""
    repo = zf.open_repository(_schema(store_url, "1.0", *extra))
    root = repo.open(mode="a")
    for node in ("wells", "meteo"):
        root[node].update(_rows(range(4)))
    root = root.commit("base")
    for node in ("wells", "meteo"):
        root[node].update(_rows(range(4, 8)))
    root.commit("base")
    return repo


def _assert_consistent_schema(repo):
    """The schema identity of the commits and the schema tags match the record stored in their snapshots."""
    # The last one is the initial snapshot of the repository.
    for commit in list(repo.ic.ancestry(branch="main"))[:-1]:
        record = repo.stored_schema(repo.ic.readonly_session(snapshot_id=commit.id))
        assert (commit.metadata["schema_version"], commit.metadata["schema_hash"]) == \
               (record["version"], record["hash"])
    for tag in repo.ic.list_tags():
        assert repo.stored_schema(repo.ic.readonly_session(tag=tag))["version"] == tag[len("schema/"):]


# Changes of the writers A and B as (node, rows), A commits first.
SCENARIOS = {
    "other_node": (("wells", _rows([0], ["b1"], 500)), ("meteo", _rows([0], ["b1"], 600))),
    "other_chunk": (("wells", _rows([0], ["b1"], 500)), ("wells", _rows([5], ["b1"], 600))),
    "same_chunk": (("wells", _rows([0], ["b1"], 500)), ("wells", _rows([1], ["b2"], 600))),
    "same_cell": (("wells", _rows([0], ["b1"], 500)), ("wells", _rows([0], ["b1"], 600))),
    "append_append": (("wells", _rows([8, 9], value=500)), ("wells", _rows([10, 11], value=600))),
    "same_append": (("wells", _rows([8, 9], value=500)), ("wells", _rows([8, 9], value=600))),
    "append_then_overwrite": (("wells", _rows([8, 9], value=500)), ("wells", _rows([0], ["b1"], 600))),
    "overwrite_then_append": (("wells", _rows([0], ["b1"], 500)), ("wells", _rows([8, 9], value=600))),
    "borehole_then_overwrite": (("wells", _rows(range(4), ["b3"], 500)), ("wells", _rows([5], ["b1"], 600))),
    "borehole_borehole": (("wells", _rows(range(4), ["b3"], 500)), ("wells", _rows(range(4), ["b4"], 600))),
}
# ConflictDetector rebases B over A, the other scenarios conflict in the same chunks or in the resized arrays.
REBASED = {"other_node", "other_chunk", "overwrite_then_append"}


def _serial(store_url, changes) -> dict:
    repo = _base(store_url)
    root = repo.open(mode="a")
    for node, rows in changes:
        root[node].update(rows)
        root = root.commit("serial")
    main = repo.open()
    return {node: _cells(main, node) for node in ("wells", "meteo")}


def _two_writers(repo, scenario):
    """Writable roots A and B of the same base with their changes, A committed, B returned."""
    (node_a, rows_a), (node_b, rows_b) = SCENARIOS[scenario]
    root_a, root_b = repo.open(mode="a"), repo.open(mode="a")
    root_a[node_a].update(rows_a)
    root_b[node_b].update(rows_b)
    root_a.commit("A")
    return root_b


@pytest.mark.parametrize("scenario", SCENARIOS)
def test_concurrent_commit_conflicts(tmp_path, scenario):
    """A commit of a stale session fails also for disjoint changes, the root stays writable with its changes."""
    repo = _base(tmp_path / "repo")
    root_b = _two_writers(repo, scenario)
    tip = repo.ic.lookup_branch("main")

    with pytest.raises(ic.ConflictError) as e:
        root_b.commit("B")

    assert e.value.actual_parent == tip
    assert repo.ic.lookup_branch("main") == tip
    assert root_b.mode == "a" and root_b.session.has_uncommitted_changes


@pytest.mark.parametrize("scenario", SCENARIOS)
def test_rebase_merges_only_disjoint_chunks(tmp_path, scenario):
    """ConflictDetector rebases changes of other nodes and chunks, unless the first commit resized the arrays."""
    repo = _base(tmp_path / "repo")
    root_b = _two_writers(repo, scenario)
    tip = repo.ic.lookup_branch("main")

    if scenario in REBASED:
        root_b.commit("B", rebase_with=ic.ConflictDetector())
        main = repo.open()
        assert {n: _cells(main, n) for n in ("wells", "meteo")} == _serial(tmp_path / "serial", SCENARIOS[scenario])
        _assert_consistent_schema(repo)
    else:
        with pytest.raises(ic.RebaseFailedError) as e:
            root_b.commit("B", rebase_with=ic.ConflictDetector())
        assert e.value.conflicts
        assert repo.ic.lookup_branch("main") == tip
        assert root_b.mode == "a"


@pytest.mark.parametrize("choice, lost", [(ic.VersionSelection.UseOurs, (0, "b1")),
                                          (ic.VersionSelection.UseTheirs, (1, "b2"))], ids=["UseOurs", "UseTheirs"])
def test_basic_conflict_solver_keeps_one_chunk_version(tmp_path, choice, lost):
    """UseOurs and UseTheirs keep one version of a chunk written by both writers, the other writer's values are lost."""
    repo = _base(tmp_path / "repo")
    root_b = _two_writers(repo, "same_chunk")

    root_b.commit("B", rebase_with=ic.BasicConflictSolver(on_chunk_conflict=choice))

    serial = _serial(tmp_path / "serial", SCENARIOS["same_chunk"])["wells"]
    cells = _cells(repo.open())
    assert {key for key in serial if cells[key] != serial[key]} == {lost}


@pytest.mark.parametrize("scenario", SCENARIOS)
def test_transaction_repeats_the_update(tmp_path, scenario):
    """The update is applied again to the new branch tip, the result is the one of the serial commits."""
    repo = _base(tmp_path / "repo")
    (node_a, rows_a), (node_b, rows_b) = SCENARIOS[scenario]
    bases = []

    def update_b(root):
        if not bases:
            repo.transaction(lambda r: r[node_a].update(rows_a), "A", tries=1)
        bases.append(root.session.snapshot_id)
        root[node_b].update(rows_b)

    snapshot = repo.transaction(update_b, "B", tries=2, metadata={"source": "B"})

    main = repo.open()
    assert {n: _cells(main, n) for n in ("wells", "meteo")} == _serial(tmp_path / "serial", SCENARIOS[scenario])
    assert len(bases) == 2
    commits = list(repo.ic.ancestry(branch="main"))
    assert [c.message for c in commits][:2] == ["B", "A"]
    assert snapshot == commits[0].id and commits[0].metadata["source"] == "B"
    _assert_consistent_schema(repo)


def test_transaction_gives_up(tmp_path):
    """A conflict in every try is raised, the commits of the other writer stay."""
    repo = _base(tmp_path / "repo")
    bases = []

    def update(root):
        bases.append(root.session.snapshot_id)
        repo.transaction(lambda r: r["wells"].update(_rows([len(bases)], ["b1"], 100 * len(bases))), "other",
                         tries=1)
        root["wells"].update(_rows([0], ["b2"], 900))

    with pytest.raises(ic.ConflictError):
        repo.transaction(update, "B", tries=2)

    assert len(bases) == 2
    assert [c.message for c in repo.ic.ancestry(branch="main")][:3] == ["other", "other", "base"]
    assert _cells(repo.open())[(0, "b2")] == 1.0


def test_transaction_without_changes(tmp_path):
    """An update that writes nothing commits nothing."""
    repo = _base(tmp_path / "repo")
    tip = repo.ic.lookup_branch("main")

    assert repo.transaction(lambda root: None, "nothing", tries=1) is None
    assert repo.ic.lookup_branch("main") == tip


def test_commit_without_changes(tmp_path):
    """IceChunk refuses an empty commit, Node.commit passes it through."""
    repo = _base(tmp_path / "repo")

    with pytest.raises(ic.SessionStateError):
        repo.open(mode="a").commit("nothing")


def test_failed_commit_can_be_rebased(tmp_path):
    """After a conflict the same root can be rebased and committed when the changes are disjoint."""
    repo = _base(tmp_path / "repo")
    root_b = _two_writers(repo, "other_node")
    with pytest.raises(ic.ConflictError):
        root_b.commit("B")

    root_b.session.rebase(ic.ConflictDetector())
    root_b.commit("B")

    assert _cells(repo.open(), "meteo")[(0, "b1")] == 600.0
    _assert_consistent_schema(repo)


def test_rebase_tries(tmp_path):
    """As in icechunk, rebase_tries limits the rebases of a commit, zero means none."""
    repo = _base(tmp_path / "repo")
    root_b = _two_writers(repo, "other_node")

    with pytest.raises(ic.ConflictError):
        root_b.commit("B", rebase_with=ic.ConflictDetector(), rebase_tries=0)
    root_b.commit("B", rebase_with=ic.ConflictDetector(), rebase_tries=1)

    assert _cells(repo.open(), "meteo")[(0, "b1")] == 600.0


def test_reader_is_isolated(tmp_path):
    """A read-only root keeps its snapshot, also for the data loaded after other commits."""
    repo = _base(tmp_path / "repo")
    reader = repo.open()
    lazy = reader["wells"].dataset["temp"]
    root = repo.open(mode="a")
    root["wells"].update(_rows([0], ["b1"], 500))
    root["wells"].update(_rows([8, 9], value=500))
    root.commit("append")

    assert _cells(repo.open())[(0, "b1")] == 500.0
    assert lazy.shape == (8, 2) and lazy.values[0, 0] == 0.0
    assert reader["wells"].dataset["temp"].shape == (8, 2)
    assert reader["wells"].at().dataset["temp"].shape == (10, 2)
    with pytest.raises(ic.SessionStateError):
        reader.commit("read only")


def test_concurrent_first_commits(tmp_path):
    """Writers of a new repository create the same groups, the later one has to repeat its transaction."""
    repo = zf.open_repository(_schema(tmp_path / "repo"))
    root_a, root_b = repo.open(mode="a"), repo.open(mode="a")
    root_a["wells"].update(_rows(range(4)))
    root_b["meteo"].update(_rows(range(4)))
    root_a.commit("A")

    with pytest.raises(ic.RebaseFailedError):
        root_b.commit("B", rebase_with=ic.ConflictDetector())
    repo.transaction(lambda root: root["meteo"].update(_rows(range(4))), "B", tries=1)

    main = repo.open()
    assert _cells(main, "wells") == _cells(main, "meteo") == _cells_of(_rows(range(4)))
    assert repo.ic.list_tags() == {"schema/1.0"}
    _assert_consistent_schema(repo)


def test_concurrent_new_schema_version(tmp_path):
    """Two writers introduce the same schema version, the later one repeats its transaction without a new tag."""
    _base(tmp_path / "repo")
    repo = zf.open_repository(_schema(tmp_path / "repo", "1.1", "soil"))
    root_a, root_b = repo.open(mode="a"), repo.open(mode="a")
    root_a["soil"].update(_rows(range(4)))
    root_b["wells"].update(_rows([0], ["b1"], 600))
    root_a.commit("A")

    with pytest.raises(ic.RebaseFailedError):
        # Both commits write the same schema record.
        root_b.commit("B", rebase_with=ic.ConflictDetector())
    repo.transaction(lambda root: root["wells"].update(_rows([0], ["b1"], 600)), "B", tries=1)

    assert repo.ic.list_tags() == {"schema/1.0", "schema/1.1"}
    assert repo.ic.lookup_tag("schema/1.1") == list(repo.ic.ancestry(branch="main"))[1].id
    assert _cells(repo.open())[(0, "b1")] == 600.0
    _assert_consistent_schema(repo)


@pytest.mark.parametrize("rebase_with", [None, ic.ConflictDetector()], ids=["plain", "rebase"])
def test_divergent_schema_versions(tmp_path, rebase_with):
    """A schema change is not rebased over another one, the repeated transaction stores the union of the nodes."""
    _base(tmp_path / "repo")
    repo_a = zf.open_repository(_schema(tmp_path / "repo", "1.1", "soil"))
    repo_b = zf.open_repository(_schema(tmp_path / "repo", "1.2", "rock"))
    root_a, root_b = repo_a.open(mode="a"), repo_b.open(mode="a")
    root_a["soil"].update(_rows(range(4)))
    root_b["rock"].update(_rows(range(4), value=600))
    root_a.commit("A")

    with pytest.raises(ic.ConflictError):
        root_b.commit("B", rebase_with=rebase_with)
    repo_b.transaction(lambda root: root["rock"].update(_rows(range(4), value=600)), "B", tries=1)

    assert set(repo_b.stored_schema(repo_b.ic.readonly_session("main"))["nodes"]) == \
           {"", "wells", "meteo", "soil", "rock"}
    assert repo_b.ic.list_tags() == {"schema/1.0", "schema/1.1", "schema/1.2"}
    for repo in (repo_a, repo_b, zf.open_repository(_schema(tmp_path / "repo"))):
        assert set(repo.open().children) == {"wells", "meteo", "soil", "rock"}
    _assert_consistent_schema(repo_b)


def test_data_commit_over_schema_change(tmp_path):
    """A rebase over a schema change would commit a stale schema identity, the transaction is repeated instead."""
    repo = _base(tmp_path / "repo")
    repo_new = zf.open_repository(_schema(tmp_path / "repo", "1.1", "soil"))
    root_new, root_old = repo_new.open(mode="a"), repo.open(mode="a")
    root_new["soil"].update(_rows(range(4)))
    root_old["wells"].update(_rows([0], ["b1"], 600))
    root_new.commit("new schema")

    with pytest.raises(ic.ConflictError, match="soil"):
        root_old.commit("old schema", rebase_with=ic.ConflictDetector())
    repo.transaction(lambda root: root["wells"].update(_rows([0], ["b1"], 600)), "old schema", tries=1)

    assert next(iter(repo.ic.ancestry(branch="main"))).metadata["schema_version"] == "1.1"
    assert _cells(repo.open())[(0, "b1")] == 600.0
    _assert_consistent_schema(repo)


def test_label_collision_is_not_repeated(tmp_path):
    """Another schema under a stored version label is an authoring error, a repeated transaction can not fix it."""
    _base(tmp_path / "repo")
    zf.open_repository(_schema(tmp_path / "repo", "1.1", "soil")).open(mode="a").commit("soil")
    repo = zf.open_repository(_schema(tmp_path / "repo", "1.1", "rock"))

    with pytest.raises(ValueError, match="1.1"):
        repo.transaction(lambda root: root["rock"].update(_rows(range(4))), "rock", tries=2)


@pytest.mark.parametrize("manual", [True, False], ids=["session_rebase", "rebase_with"])
def test_rebased_schema_commit_is_tagged(tmp_path, manual):
    """A schema change committed after a failed commit of the same root still gets its tag."""
    repo = _base(tmp_path / "repo")
    repo_new = zf.open_repository(_schema(tmp_path / "repo", "1.1", "soil"))
    root_new, root_old = repo_new.open(mode="a"), repo.open(mode="a")
    root_new["soil"].update(_rows(range(4)))
    root_old["wells"].update(_rows([0], ["b1"], 600))
    root_old.commit("data")
    with pytest.raises(ic.ConflictError):
        root_new.commit("new schema")

    if manual:
        root_new.session.rebase(ic.ConflictDetector())
        root_new.commit("new schema")
    else:
        root_new.commit("new schema", rebase_with=ic.ConflictDetector())

    assert repo.ic.lookup_tag("schema/1.1") == repo.ic.lookup_branch("main")
    _assert_consistent_schema(repo)


@pytest.mark.parametrize("failed_commit", [False, True], ids=["rebase", "failed_commit"])
def test_manual_rebase_keeps_other_schema_nodes(tmp_path, failed_commit):
    """A root rebased over a schema change can not store its older node list."""
    _base(tmp_path / "repo")
    repo_a = zf.open_repository(_schema(tmp_path / "repo", "1.1", "soil"))
    repo_b = zf.open_repository(_schema(tmp_path / "repo", "1.2", "rock"))
    root_a, root_b = repo_a.open(mode="a"), repo_b.open(mode="a")
    root_a["soil"].update(_rows(range(4)))
    root_b["rock"].update(_rows(range(4)))
    root_a.commit("A")
    if failed_commit:
        with pytest.raises(ic.ConflictError):
            root_b.commit("B")

    with pytest.raises(ic.ConflictError):
        # After the failed commit already the rebase conflicts on the schema record.
        root_b.session.rebase(ic.ConflictDetector())
        root_b.commit("B")

    assert "soil" in repo_b.stored_schema(repo_b.ic.readonly_session("main"))["nodes"]
    _assert_consistent_schema(repo_b)


def test_branch_reset_under_writer(tmp_path):
    """A writer opened before a branch reset repeats its transaction on the reset branch."""
    repo = _base(tmp_path / "repo")
    good = repo.ic.lookup_branch("main")
    root = repo.open(mode="a")
    root["wells"].update(_rows([8], value=900))
    root.commit("bad import")
    bases = []

    def update(root):
        if not bases:
            repo.ic.reset_branch("main", good)
        bases.append(root.session.snapshot_id)
        root["meteo"].update(_rows([0], ["b1"], 600))

    repo.transaction(update, "B", tries=2)

    assert len(bases) == 2
    assert max(t for t, _ in _cells(repo.open(), "wells")) == 7
    assert _cells(repo.open(), "meteo")[(0, "b1")] == 600.0


def test_schema_version_after_branch_reset(tmp_path):
    """A reset to a state before a schema version does not take its label, the same schema is stored again."""
    repo = _base(tmp_path / "repo")
    before = repo.ic.lookup_branch("main")
    repo_new = zf.open_repository(_schema(tmp_path / "repo", "1.1", "soil"))
    repo_new.transaction(lambda root: root["soil"].update(_rows(range(4))), "soil", tries=1)
    tagged = repo.ic.lookup_tag("schema/1.1")
    repo.ic.reset_branch("main", before)

    repo_new.transaction(lambda root: root["soil"].update(_rows(range(4))), "soil again", tries=1)

    assert repo.ic.lookup_tag("schema/1.1") == tagged
    assert next(iter(repo.ic.ancestry(branch="main"))).metadata["schema_version"] == "1.1"
    _assert_consistent_schema(repo)


def test_schema_record_is_updated_in_place(tmp_path):
    """A new schema version rewrites the chunk of the schema record, a rebase could duplicate a deleted array."""
    repo = _base(tmp_path / "repo")
    before = repo.ic.lookup_branch("main")
    root = zf.open_repository(_schema(tmp_path / "repo", "1.1", "soil")).open(mode="a")
    root["soil"].update(_rows(range(4)))
    root.commit("soil")

    diff = repo.ic.diff(from_snapshot_id=before, to_branch="main")
    assert "/__zf__/schema" in diff.updated_chunks
    assert "/__zf__/schema" not in diff.deleted_arrays | diff.new_arrays


def test_untagged_schema_version_is_not_reused(tmp_path, monkeypatch):
    """A writer stopped between the commit and its tag leaves the version untagged, its label is still taken."""
    _base(tmp_path / "repo")
    repo = zf.open_repository(_schema(tmp_path / "repo", "1.1", "soil"))
    root = repo.open(mode="a")
    root["soil"].update(_rows(range(4)))

    def stop(*args):
        raise KeyboardInterrupt

    with monkeypatch.context() as m:
        m.setattr(repo.ic, "create_tag", stop)
        with pytest.raises(KeyboardInterrupt):
            root.commit("soil")
    repo.transaction(lambda root: root["wells"].update(_rows([0], ["b1"], 600)), "data", tries=1)
    other = zf.open_repository(_schema(tmp_path / "repo", "1.1", "rock"))

    with pytest.raises(ValueError, match="1.1"):
        other.transaction(lambda root: root["rock"].update(_rows(range(4))), "rock", tries=2)
    assert repo.ic.list_tags() == {"schema/1.0"}
    _assert_consistent_schema(repo)
