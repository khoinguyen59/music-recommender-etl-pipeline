"""Commit candidate listens and the exact Parquet cursor in one transaction."""

from bisect import bisect_left
import json
import time

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from .dump import RangeFile, next_member
from .io import MIB, sha
from .profiles import timestamp, valid_id
from .policy import interactions


BATCH_SIZE = 2000  # Frozen into the plan; changing it requires a new state.
EXPECTED_COLUMNS = {"listened_at", "created", "user_id", "recording_msid", "artist_name", "release_name", "recording_name", "recording_mbid", "release_mbid", "artist_credit_mbids", "artist_credit_id"}


def normalize(row, name, member, row_group, ordinal):
    at = timestamp(row["listened_at"])
    msid = valid_id(row.get("recording_msid"))
    mid = valid_id(row.get("recording_mbid"))
    identity = [row["user_id"], at, msid or [row.get("recording_name"), row.get("artist_name")]]
    result = {"user_id": name, "listenbrainz_numeric_id": row["user_id"], "listened_at": at,
              "recording_msid": msid, "recording_mbid": mid, "track_name": row.get("recording_name"),
              "source_recording_mbid": mid,
              "artist_name": row.get("artist_name"), "release_name": row.get("release_name"),
              "source_release_mbid": valid_id(row.get("release_mbid")),
              "source_artist_mbids": [v for x in row.get("artist_credit_mbids") or [] if (v := valid_id(x))],
              "inserted_at": timestamp(row["created"]),
              "mapping_source": "spark_resolved_metadata" if row.get("artist_credit_id") is not None else "spark_client_metadata",
              "source": {"member": member, "row_group": row_group, "row": ordinal},
              "dedup_key_strength": "user_timestamp_msid" if msid else "user_timestamp_source_names"}
    encoded = json.dumps(result, ensure_ascii=False)
    if len(encoded.encode("utf-8")) > 16 * 1024:
        raise ValueError("Normalized listen exceeds 16 KiB; refusing an unbounded DB row")
    return sha(json.dumps(identity, ensure_ascii=False).encode()), result, encoded


def candidate_rows(batch, user_ids):
    """Convert only candidates; preserve their original row offsets for provenance."""
    column = batch.column(batch.schema.get_field_index("user_id"))
    if column.type != pa.int64():
        # Keep the original Python lookup semantics for other representations.
        return batch.to_pylist(), None
    mask = pc.fill_null(pc.is_in(column, value_set=user_ids), False)
    matched = pc.sum(mask).as_py() or 0
    if matched == 0:
        return [], []
    if matched == batch.num_rows:
        return batch.to_pylist(), None
    offsets = pc.indices_nonzero(mask).to_pylist()
    return batch.filter(mask).to_pylist(), offsets


def commit_batch(state, member, group, batch_no, rows, users, next_cursor, *, source_rows=None, row_offsets=None):
    """This function is also exercised by fault-injection tests."""
    source_rows = len(rows) if source_rows is None else source_rows
    if source_rows < len(rows) or (row_offsets is None and source_rows != len(rows)):
        raise ValueError("Filtered rows require their original source row offsets")
    if row_offsets is None:
        row_offsets = range(len(rows))
    elif len(row_offsets) != len(rows) or any(type(i) is not int or not 0 <= i < source_rows for i in row_offsets):
        raise ValueError("Invalid original row offsets")
    if any(a >= b for a, b in zip(row_offsets, row_offsets[1:])):
        raise ValueError("Original row offsets must be strictly increasing")
    key = (member["header_offset"], group, batch_no)
    with state.transaction(64 * MIB):
        if not state.db.execute("SELECT 1 FROM batches WHERE member_offset=? AND row_group=? AND batch=?", key).fetchone():
            events, recordings = [], set()
            for offset, row in zip(row_offsets, rows, strict=True):
                name = users.get(row["user_id"])
                if name is None:
                    continue
                ordinal = batch_no * BATCH_SIZE + offset
                event, value, encoded = normalize(row, name, member["name"], group, ordinal)
                events.append((event, row["user_id"], value["listened_at"], value["recording_mbid"], encoded))
                if value["recording_mbid"]:
                    recordings.add(value["recording_mbid"])
            inserted = state.db.executemany("INSERT OR IGNORE INTO listens VALUES (?,?,?,?,?)", events)
            added = inserted.rowcount
            if added < 0:
                raise RuntimeError("SQLite did not return an inserted-row count")
            state.db.executemany("INSERT OR IGNORE INTO recordings(mbid) VALUES (?)", [(mid,) for mid in sorted(recordings)])
            state.db.execute("INSERT INTO batches VALUES (?,?,?,?)", (*key, source_rows))
            state.set("listens_stored_count", state.get("listens_stored_count", 0) + added)
            state.bump_revision()
        state.set("scan_cursor", next_cursor)


def scan(state, http, source, max_batches=None, max_members=None, max_row_group_mib=512, *, inventory=None, history_sink=None):
    if state.get("scan_done"):
        return True
    users = history_sink.users if history_sink else {r["numeric_id"]: r["name"] for r in state.db.execute("SELECT name,numeric_id FROM users WHERE status='eligible'")}
    sorted_ids = sorted(users)
    user_ids = pa.array(sorted_ids, type=pa.int64())
    state.snapshot("listens", status="running", source_url=source["url"], archive_bytes=source["bytes"])
    new_mode, last_stats = interactions(state), time.monotonic()
    if history_sink is None:
        with state.transaction(8 * MIB):
            state.db.execute("INSERT OR IGNORE INTO recordings(mbid) SELECT DISTINCT recording_mbid FROM feedback JOIN users USING(name) WHERE users.status='eligible' AND recording_mbid IS NOT NULL")
    cursor = state.get("scan_cursor", {"tar_offset": 0, "group": 0, "batch": 0})
    batches, members = 0, 0
    while cursor["tar_offset"] < source["bytes"]:
        cached = inventory.get(cursor['tar_offset']) if inventory else None
        member = cached.get('member') if cached else next_member(http, source, cursor['tar_offset'])
        if inventory and cached is None:
            inventory.put(cursor['tar_offset'],{'member':member})
        if member is None:
            if state.get("parquet_members_done", 0) == 0:
                raise ValueError("No completed Parquet members; refusing to mark an empty/wrong TAR as a full scan")
            with state.transaction(8 * MIB):
                state.set("scan_done", True)
                state.set("scan_cursor", {"tar_offset": source["bytes"], "group": 0, "batch": 0})
            state.snapshot("listens", scan_percent=100, archive_bytes_visited=source["bytes"])
            return True
        state.progress(force=True, current_member=member["name"], archive_bytes_visited=member["header_offset"],
                       scan_percent=100 * member["header_offset"] / source["bytes"])
        if member["regular"] and member["name"].endswith(".parquet"):
            ranges = cached.get('user_ranges') if cached else None
            if ranges and all(r is not None for r in ranges):
                relevant = any((i:=bisect_left(sorted_ids,r[0]))<len(sorted_ids) and sorted_ids[i]<=r[1] for r in ranges)
                if not relevant:
                    cursor={'tar_offset':member['next_offset'],'group':0,'batch':0}
                    with state.transaction(8*MIB):
                        state.set('scan_cursor',cursor)
                        state.set('parquet_members_done',state.get('parquet_members_done',0)+1)
                    state.progress(force=True,scan_percent=100*cursor['tar_offset']/source['bytes'],inventory_member_pruned=True)
                    continue
            with RangeFile(http, source, member["data_offset"], member["size"]) as remote:
                parquet = pq.ParquetFile(remote, pre_buffer=False, buffer_size=0)
                if set(parquet.schema_arrow.names) != EXPECTED_COLUMNS:
                    raise ValueError("Spark schema changed; inspect source and migrate before resuming")
                user_column = parquet.schema.names.index("user_id")
                if inventory and not ranges:
                    values=[]
                    for index in range(parquet.metadata.num_row_groups):
                        stat=parquet.metadata.row_group(index).column(user_column).statistics
                        values.append([stat.min,stat.max] if stat is not None and stat.has_min_max and type(stat.min) is int and type(stat.max) is int else None)
                    inventory.put(member['header_offset'],{'member':member,'user_ranges':values})
                for group in range(cursor["group"], parquet.metadata.num_row_groups):
                    info = parquet.metadata.row_group(group)
                    stats = info.column(user_column).statistics
                    skip = not sorted_ids
                    if stats is not None and stats.has_min_max and sorted_ids:
                        index = bisect_left(sorted_ids, stats.min)
                        skip = index >= len(sorted_ids) or sorted_ids[index] > stats.max
                    if skip:
                        cursor = {"tar_offset": member["header_offset"], "group": group + 1, "batch": 0}
                        with state.transaction(8 * MIB):
                            state.set("scan_cursor", cursor)
                        state.progress(current_row_group=group, row_groups_total=parquet.metadata.num_row_groups, row_group_pruned=True)
                        continue
                    if info.total_byte_size > max_row_group_mib * MIB:
                        raise ValueError(f"Parquet row group above {max_row_group_mib} MiB uncompressed; increase --max-row-group-mib only if RAM permits")
                    for batch_no, batch in enumerate(parquet.iter_batches(batch_size=BATCH_SIZE, row_groups=[group], use_threads=False)):
                        if group == cursor["group"] and batch_no < cursor["batch"]:
                            continue
                        cursor = {"tar_offset": member["header_offset"], "group": group, "batch": batch_no + 1}
                        rows, offsets = candidate_rows(batch, user_ids)
                        commit = history_sink.commit_batch if history_sink else commit_batch
                        commit(state, member, group, batch_no, rows, users, cursor,
                               source_rows=batch.num_rows, row_offsets=offsets)
                        batches += 1
                        fields = {'current_member': member['name'], 'current_row_group': group,
                                  'row_groups_total': parquet.metadata.num_row_groups, 'current_batch': batch_no,
                                  'network_bytes_this_run': http.network_bytes}
                        if new_mode and time.monotonic() - last_stats < 10:
                            state.progress(listens_stored=state.get('listens_stored_count', 0), **fields)
                        else:
                            state.snapshot('listens', **fields)
                            last_stats = time.monotonic()
                        if max_batches and batches >= max_batches:
                            state.snapshot("listens", status="bounded_stop")
                            return False
                    cursor = {"tar_offset": member["header_offset"], "group": group + 1, "batch": 0}
                    with state.transaction(8 * MIB):
                        state.set("scan_cursor", cursor)
        cursor = {"tar_offset": member["next_offset"], "group": 0, "batch": 0}
        with state.transaction(8 * MIB):
            state.set("scan_cursor", cursor)
            if member["regular"] and member["name"].endswith(".parquet"):
                state.set("parquet_members_done", state.get("parquet_members_done", 0) + 1)
        members += 1
        state.progress(force=True, archive_bytes_visited=cursor["tar_offset"], scan_percent=100 * cursor["tar_offset"] / source["bytes"])
        if max_members and members >= max_members:
            state.snapshot("listens", status="bounded_stop")
            return False
    raise ValueError("Archive exhausted without end marker")
