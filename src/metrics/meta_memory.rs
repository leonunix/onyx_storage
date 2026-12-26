use serde::Serialize;

/// Per-shard buffer ring statistics.
#[derive(Debug, Clone, Default, Serialize)]
pub struct BufferShardSnapshot {
    pub shard_idx: usize,
    pub used_bytes: u64,
    pub capacity_bytes: u64,
    pub fill_pct: u8,
    pub pending_entries: u64,
    /// Monotonic foreground counters; consumers derive per-window shard IOPS.
    pub append_ops: u64,
    pub append_bytes: u64,
    pub reserve_wait_ns: u64,
    pub head_offset: u64,
    pub tail_offset: u64,
    /// Total entries in log_order (both flushed and unflushed).
    pub log_order_len: usize,
    /// Entries flushed but stuck behind the head-of-line blocker.
    pub flushed_seqs_len: usize,
    /// Seq of the front entry in log_order (the head-of-line blocker), if any.
    pub head_seq: Option<u64>,
    /// Why the physical head cannot currently move.
    pub head_block_reason: &'static str,
    /// Remaining unflushed 4KB blocks for the head-of-line seq, if known.
    pub head_remaining_lbas: Option<u32>,
    /// Age of the head-of-line seq in milliseconds, if known.
    pub head_age_ms: Option<u64>,
    /// How long the current seq has continuously remained at the head/front.
    pub head_residency_ms: Option<u64>,
    /// Oldest logical entry that has not completed MetaDB apply on this shard.
    pub oldest_pending_seq: Option<u64>,
    /// Time since the oldest logical pending entry entered the shard.
    pub oldest_pending_age_ms: Option<u64>,
    /// Manifest-gated release calls and their cumulative effects.
    pub release_calls: u64,
    pub released_entries: u64,
    pub released_bytes: u64,
    /// Last manifest buffer frontier passed to `release_below`.
    pub last_release_cap: u64,
    /// Entries staged for the sync thread but not yet part of the current
    /// fdatasync batch.
    pub staged_entries: usize,
    /// Payloads still resident only for the sync-before-publish window.
    pub volatile_payloads: usize,
    /// Acknowledged writes that cannot be read back from LV2 at present.
    pub unreadable_entries: usize,
    /// Acknowledged writes that recovery did not find in any copy of LV2.
    #[serde(default)]
    pub lost_entries: usize,
    /// Acknowledged writes that recovery had to take from another copy of LV2.
    #[serde(default)]
    pub restored_entries: usize,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct MetaMemorySnapshot {
    /// 0 = threads-off/all-slots, 1 = threads-on legacy one-shot,
    /// 2 = threads-on bounded streaming.
    pub rc_checkpoint_mode: u64,
    /// Independent low-frequency checkpoint timelines from MetaDB. Sync N and
    /// quiesce N+1 may overlap, so they must not share one phase gauge.
    pub checkpoint_sync_bfg: u64,
    pub checkpoint_sync_kind: u64,
    pub checkpoint_sync_phase: u64,
    pub checkpoint_sync_transition_seq: u64,
    pub checkpoint_sync_started_unix_us: u64,
    pub checkpoint_sync_phase_started_unix_us: u64,
    pub checkpoint_quiesce_bfg: u64,
    pub checkpoint_quiesce_phase: u64,
    pub checkpoint_quiesce_transition_seq: u64,
    pub checkpoint_quiesce_started_unix_us: u64,
    pub checkpoint_quiesce_phase_started_unix_us: u64,
    pub block_cache_capacity_bytes: Option<u64>,
    pub block_cache_usage_bytes: Option<u64>,
    pub block_cache_pinned_usage_bytes: Option<u64>,
    pub cur_size_all_mem_tables_bytes: u64,
    pub size_all_mem_tables_bytes: u64,
    pub estimate_table_readers_mem_bytes: u64,
    pub last_applied_lsn: u64,
    pub high_water_pages: u64,
    pub free_list_pages: u64,
    /// Fixed meta-device capacity in pages (0 = growable file backend):
    /// `capacity - high_water + free_list` is the headroom left for
    /// copy-on-write checkpoints.
    pub meta_capacity_pages: u64,
    pub dedup_index_ssts: u64,
    pub dedup_index_records: u64,
    pub dedup_l0_distinct_fps: u64,
    pub dedup_l0_approx_bytes: u64,
    pub dedup_l1_entries: u64,
    pub cache_hits: u64,
    pub cache_misses: u64,
    pub cache_evictions: u64,
    pub cache_current_pages: u64,
    pub cache_capacity_bytes: u64,
    pub cache_pinned_pages: u64,
    pub cache_pin_budget_bytes: u64,
    /// metadb's process-wide `Page` buffer pool. Counters are cumulative;
    /// `page_pool_fresh / page_pool_takes` is the miss rate and the arm's
    /// self-proof (on: ~0 in steady state; off: takes stop, `bypass` counts).
    pub page_pool_enabled: bool,
    pub page_pool_takes: u64,
    pub page_pool_fresh: u64,
    pub page_pool_releases: u64,
    pub page_pool_overflow: u64,
    pub page_pool_bypass: u64,
    pub page_pool_free_pages: u64,
    pub page_pool_peak_free_pages: u64,
    pub page_pool_max_free_pages: u64,
    /// metadb L2P leaf unit dict (process-wide, cumulative): overwrites that
    /// rewrote their dead unit in place vs full-page compactions. The arm's
    /// self-proof for `metadb-leaf-reuse` (off: `in_place` stops moving).
    pub leaf_unit_reuse_enabled: bool,
    pub leaf_unit_in_place_reuses: u64,
    pub leaf_unit_compactions: u64,
    pub commit_attempts: u64,
    pub commit_success: u64,
    pub commit_errors: u64,
    pub commit_empty: u64,
    pub commit_ops: u64,
    pub commit_wal_body_bytes: u64,
    pub commit_wal_body_bytes_max: u64,
    pub commit_total_us: u64,
    pub commit_total_max_us: u64,
    pub commit_wal_submit_us: u64,
    pub commit_wal_submit_max_us: u64,
    pub commit_drop_gate_wait_us: u64,
    pub commit_drop_gate_wait_max_us: u64,
    pub commit_bfg_admission_wait_us: u64,
    pub commit_bfg_admission_wait_max_us: u64,
    pub commit_apply_wait_us: u64,
    pub commit_apply_wait_max_us: u64,
    pub commit_apply_gate_wait_us: u64,
    pub commit_apply_gate_wait_max_us: u64,
    pub commit_finish_global_wait_us: u64,
    pub commit_finish_global_wait_max_us: u64,
    pub commit_apply_us: u64,
    pub commit_apply_max_us: u64,
    // Direct L2P apply on the commit thread.
    pub commit_direct_apply_count: u64,
    pub commit_direct_apply_us: u64,
    pub commit_direct_apply_max_us: u64,
    pub commit_apply_l2p_wait_us: u64,
    pub commit_apply_l2p_wait_max_us: u64,
    pub commit_apply_rc_enqueue_us: u64,
    pub commit_apply_rc_enqueue_max_us: u64,
    pub commit_apply_rc_wait_us: u64,
    pub commit_apply_rc_wait_max_us: u64,
    pub commit_apply_dedup_enqueue_us: u64,
    pub commit_apply_dedup_enqueue_max_us: u64,
    pub commit_apply_dedup_wait_us: u64,
    pub commit_apply_dedup_wait_max_us: u64,
    pub commit_plan_us: u64,
    pub commit_plan_max_us: u64,
    pub commit_encode_us: u64,
    pub commit_encode_max_us: u64,
    pub commit_unlogged_gate_wait_us: u64,
    pub commit_unlogged_gate_wait_max_us: u64,
    pub commit_checkpoint_unlogged_us: u64,
    pub commit_checkpoint_unlogged_max_us: u64,
    pub commit_read_held_us: u64,
    pub commit_read_held_max_us: u64,
    pub wal_submit_calls: u64,
    pub wal_submit_wait_us: u64,
    pub wal_submit_wait_max_us: u64,
    /// `wal_submit_wait_us` decomposed into three per-submit segments:
    /// caller-to-writer queue wait, writer-side busy window, and ack
    /// wake roundtrip. Useful for attributing the 1.73ms median we see
    /// on randwrite workloads — wal_submit_wait_us is the only metric
    /// observable from the commit path, but it lumps three independent
    /// pipeline stages together.
    pub wal_queue_wait_us: u64,
    pub wal_queue_wait_max_us: u64,
    pub wal_writer_busy_us: u64,
    pub wal_writer_busy_max_us: u64,
    pub wal_wake_roundtrip_us: u64,
    pub wal_wake_roundtrip_max_us: u64,
    pub wal_batches: u64,
    pub wal_records: u64,
    pub wal_bytes: u64,
    pub wal_rotates: u64,
    pub wal_fsyncs: u64,
    pub wal_write_us: u64,
    pub wal_write_max_us: u64,
    pub wal_fsync_us: u64,
    pub wal_fsync_max_us: u64,
    pub wal_batch_records_max: u64,
    pub wal_batch_bytes_max: u64,
    pub range_delete_calls: u64,
    pub range_delete_success: u64,
    pub range_delete_errors: u64,
    pub range_delete_noop: u64,
    pub range_delete_captured_entries: u64,
    pub range_delete_chunks: u64,
    pub range_delete_total_us: u64,
    pub range_delete_total_max_us: u64,
    pub cleanup_calls: u64,
    pub cleanup_success: u64,
    pub cleanup_errors: u64,
    pub cleanup_noop: u64,
    pub cleanup_pbas: u64,
    pub cleanup_hashes_found: u64,
    pub cleanup_forward_checks: u64,
    pub cleanup_tombstones_emitted: u64,
    pub cleanup_tx_ops: u64,
    pub cleanup_total_us: u64,
    pub cleanup_total_max_us: u64,
    pub cleanup_scan_us: u64,
    pub cleanup_scan_max_us: u64,
    pub cleanup_forward_check_us: u64,
    pub cleanup_forward_check_max_us: u64,
    pub cleanup_commit_us: u64,
    pub cleanup_commit_max_us: u64,
    pub apply_l2p_put_count: u64,
    pub apply_l2p_put_us: u64,
    pub apply_l2p_put_max_us: u64,
    pub apply_l2p_delete_count: u64,
    pub apply_l2p_delete_us: u64,
    pub apply_l2p_delete_max_us: u64,
    pub apply_l2p_remap_count: u64,
    pub apply_l2p_remap_us: u64,
    pub apply_l2p_remap_max_us: u64,
    pub apply_l2p_remap_range_count: u64,
    pub apply_l2p_remap_range_lbas: u64,
    pub apply_l2p_remap_range_us: u64,
    pub apply_l2p_remap_range_max_us: u64,
    pub apply_l2p_range_delete_count: u64,
    pub apply_l2p_range_delete_us: u64,
    pub apply_l2p_range_delete_max_us: u64,
    pub apply_refcount_count: u64,
    pub apply_refcount_us: u64,
    pub apply_refcount_max_us: u64,
    pub apply_refcount_batch_count: u64,
    pub apply_refcount_batch_actions: u64,
    pub apply_refcount_batch_pbas: u64,
    pub apply_refcount_breakdown_sampled_pbas: u64,
    pub apply_refcount_pba_grouping_us: u64,
    pub apply_refcount_pba_grouping_max_us: u64,
    pub apply_refcount_base_page_lookup_us: u64,
    pub apply_refcount_base_page_lookup_max_us: u64,
    pub apply_refcount_base_lookup_attempts: u64,
    pub apply_refcount_epoch_retries: u64,
    pub apply_refcount_fold_lock_wait_us: u64,
    pub apply_refcount_fold_lock_wait_max_us: u64,
    pub apply_refcount_slot_lock_wait_us: u64,
    pub apply_refcount_slot_lock_wait_max_us: u64,
    pub apply_refcount_pending_slot_scan_us: u64,
    pub apply_refcount_pending_slot_scan_max_us: u64,
    pub apply_refcount_delta_merge_us: u64,
    pub apply_refcount_delta_merge_max_us: u64,
    pub apply_dedup_count: u64,
    pub apply_dedup_us: u64,
    pub apply_dedup_max_us: u64,
    pub dedup_lane_tasks: u64,
    pub dedup_lane_ops: u64,
    pub dedup_lane_ready_queue_wait_us: u64,
    pub dedup_lane_ready_queue_wait_max_us: u64,
    pub dedup_lane_exec_us: u64,
    pub dedup_lane_exec_max_us: u64,
    pub dedup_lane_idle_us: u64,
    pub dedup_lane_idle_max_us: u64,
    pub dedup_lane_wakeups: u64,
    pub dedup_lane_empty_wakeups: u64,
    pub dedup_lane_burst_total: u64,
    pub dedup_lane_burst_max: u64,
    pub dedup_lane_queue_depth_max: u64,
    pub l2p_apply_lane_tasks: u64,
    pub l2p_apply_lane_queue_depth_max: u64,
    pub l2p_apply_lane_queue_wait_us: u64,
    pub l2p_apply_lane_queue_wait_max_us: u64,
    pub l2p_apply_lane_exec_us: u64,
    pub l2p_apply_lane_exec_max_us: u64,
    pub l2p_apply_lane_idle_us: u64,
    pub l2p_apply_lane_idle_max_us: u64,
    pub l2p_apply_lane_wakeups: u64,
    pub l2p_apply_lane_empty_wakeups: u64,
    pub l2p_apply_lane_burst_total: u64,
    pub l2p_apply_lane_burst_max: u64,
    pub rc_apply_lane_tasks: u64,
    pub rc_apply_lane_queue_depth_max: u64,
    pub rc_apply_lane_queue_wait_us: u64,
    pub rc_apply_lane_queue_wait_max_us: u64,
    pub rc_apply_lane_exec_us: u64,
    pub rc_apply_lane_exec_max_us: u64,
    pub rc_apply_lane_idle_us: u64,
    pub rc_apply_lane_idle_max_us: u64,
    pub rc_apply_lane_pending_set_wait_us: u64,
    pub rc_apply_lane_pending_set_wait_max_us: u64,
    pub rc_apply_lane_reserved_hold_us: u64,
    pub rc_apply_lane_reserved_hold_max_us: u64,
    pub rc_apply_lane_reserved_hold_active: u64,
    pub rc_apply_lane_reserved_hold_active_max: u64,
    pub rc_apply_lane_wakeups: u64,
    pub rc_apply_lane_empty_wakeups: u64,
    pub rc_apply_lane_burst_total: u64,
    pub rc_apply_lane_burst_max: u64,
    pub l2p_apply_lane_shard_tasks: Vec<u64>,
    pub l2p_apply_lane_shard_queue_depth_max: Vec<u64>,
    pub l2p_apply_lane_shard_queue_wait_us: Vec<u64>,
    pub l2p_apply_lane_shard_queue_wait_max_us: Vec<u64>,
    pub l2p_apply_lane_shard_exec_us: Vec<u64>,
    pub l2p_apply_lane_shard_exec_max_us: Vec<u64>,
    pub l2p_apply_lane_shard_idle_us: Vec<u64>,
    pub l2p_apply_lane_shard_wakeups: Vec<u64>,
    pub l2p_apply_lane_shard_empty_wakeups: Vec<u64>,
    pub l2p_apply_lane_shard_burst_total: Vec<u64>,
    pub l2p_apply_lane_shard_burst_max: Vec<u64>,
    pub rc_apply_lane_shard_tasks: Vec<u64>,
    pub rc_apply_lane_shard_queue_depth_max: Vec<u64>,
    pub rc_apply_lane_shard_queue_wait_us: Vec<u64>,
    pub rc_apply_lane_shard_queue_wait_max_us: Vec<u64>,
    pub rc_apply_lane_shard_exec_us: Vec<u64>,
    pub rc_apply_lane_shard_exec_max_us: Vec<u64>,
    pub rc_apply_lane_shard_idle_us: Vec<u64>,
    pub rc_apply_lane_shard_pending_set_wait_us: Vec<u64>,
    pub rc_apply_lane_shard_pending_set_wait_max_us: Vec<u64>,
    pub rc_apply_lane_shard_wakeups: Vec<u64>,
    pub rc_apply_lane_shard_empty_wakeups: Vec<u64>,
    pub rc_apply_lane_shard_burst_total: Vec<u64>,
    pub rc_apply_lane_shard_burst_max: Vec<u64>,
    pub dedup_apply_guard_count: u64,
    pub dedup_apply_guard_us: u64,
    pub dedup_apply_guard_max_us: u64,
    pub dedup_apply_forward_put_count: u64,
    pub dedup_apply_forward_put_us: u64,
    pub dedup_apply_forward_put_max_us: u64,
    pub dedup_apply_forward_delete_count: u64,
    pub dedup_apply_forward_delete_us: u64,
    pub dedup_apply_forward_delete_max_us: u64,
    pub dedup_apply_reverse_put_count: u64,
    pub dedup_apply_reverse_put_us: u64,
    pub dedup_apply_reverse_put_max_us: u64,
    pub dedup_apply_reverse_delete_count: u64,
    pub dedup_apply_reverse_delete_us: u64,
    pub dedup_apply_reverse_delete_max_us: u64,
    pub dedup_put_l0_insert_us: u64,
    pub dedup_put_l0_insert_max_us: u64,
    pub dedup_put_l1_put_us: u64,
    pub dedup_put_l1_put_max_us: u64,
    pub dedup_put_cuckoo_update_existing_us: u64,
    pub dedup_put_cuckoo_update_existing_max_us: u64,
    pub dedup_put_cuckoo_free_slots_us: u64,
    pub dedup_put_cuckoo_free_slots_max_us: u64,
    pub dedup_put_cuckoo_try_insert_empty_us: u64,
    pub dedup_put_cuckoo_try_insert_empty_max_us: u64,
    pub dedup_put_cuckoo_evict_and_insert_us: u64,
    pub dedup_put_cuckoo_evict_and_insert_max_us: u64,
    pub dedup_put_cuckoo_page_read_cache_wait_us: u64,
    pub dedup_put_cuckoo_page_read_cache_wait_max_us: u64,
    pub dedup_put_cuckoo_page_alloc_us: u64,
    pub dedup_put_cuckoo_page_alloc_max_us: u64,
    pub dedup_put_cuckoo_page_write_publish_us: u64,
    pub dedup_put_cuckoo_page_write_publish_max_us: u64,
    pub dedup_put_cuckoo_bucket_lock_wait_us: u64,
    pub dedup_put_cuckoo_bucket_lock_wait_max_us: u64,
    pub l2p_get_calls: u64,
    pub l2p_get_lock_wait_us: u64,
    pub l2p_get_lock_wait_max_us: u64,
    pub l2p_get_tree_walk_us: u64,
    pub l2p_get_tree_walk_max_us: u64,
    pub l2p_multi_get_calls: u64,
    pub l2p_multi_get_lbas: u64,
    pub l2p_multi_get_pin_us: u64,
    pub l2p_multi_get_pin_max_us: u64,
    pub l2p_multi_get_volume_us: u64,
    pub l2p_multi_get_volume_max_us: u64,
    pub l2p_multi_get_sort_us: u64,
    pub l2p_multi_get_sort_max_us: u64,
    pub l2p_multi_get_view_us: u64,
    pub l2p_multi_get_view_max_us: u64,
    pub l2p_multi_get_tree_us: u64,
    pub l2p_multi_get_tree_max_us: u64,
    // Per-phase flush timers. Splits `Db::flush()` so we can see whether
    // the long pole is the apply_gate write barrier, the dirty-page IO,
    // the manifest commit, or the post-flush install/reclaim.
    pub flush_calls: u64,
    pub flush_total_us: u64,
    pub flush_total_max_us: u64,
    pub flush_calls_steady: u64,
    pub flush_total_us_steady: u64,
    pub flush_total_max_us_steady: u64,
    pub flush_calls_forced: u64,
    pub flush_total_us_forced: u64,
    pub flush_total_max_us_forced: u64,
    pub flush_gate_wait_us: u64,
    pub flush_gate_wait_max_us: u64,
    pub flush_gate_hold_us: u64,
    pub flush_gate_hold_max_us: u64,
    pub flush_dedup_drain_us: u64,
    pub flush_dedup_drain_max_us: u64,
    pub flush_l2p_fold_us: u64,
    pub flush_l2p_fold_max_us: u64,
    pub l2p_buffer_compaction_cycles: u64,
    pub l2p_buffer_compaction_entries: u64,
    pub l2p_buffer_compaction_us: u64,
    pub l2p_buffer_compaction_max_us: u64,
    pub l2p_buffer_compaction_leaves: u64,
    pub l2p_buffer_compaction_chunks: u64,
    pub l2p_buffer_compaction_plan_us: u64,
    pub l2p_buffer_compaction_plan_max_us: u64,
    pub l2p_buffer_compaction_tree_wait_us: u64,
    pub l2p_buffer_compaction_tree_wait_max_us: u64,
    pub l2p_buffer_compaction_apply_us: u64,
    pub l2p_buffer_compaction_apply_max_us: u64,
    pub l2p_buffer_compaction_publish_us: u64,
    pub l2p_buffer_compaction_publish_max_us: u64,
    pub l2p_buffer_compaction_finish_us: u64,
    pub l2p_buffer_compaction_finish_max_us: u64,
    pub l2p_prefold_attempts: u64,
    pub l2p_prefold_completed: u64,
    pub l2p_prefold_skipped: u64,
    pub l2p_prefold_errors: u64,
    pub l2p_prefold_us: u64,
    pub l2p_prefold_max_us: u64,
    pub l2p_prefold_wait_us: u64,
    pub l2p_prefold_wait_max_us: u64,
    pub flush_sample_us: u64,
    pub flush_sample_max_us: u64,
    pub flush_sample_us_steady: u64,
    pub flush_sample_max_us_steady: u64,
    pub flush_sample_us_forced: u64,
    pub flush_sample_max_us_forced: u64,
    pub flush_sample_l2p_dirty_pages: u64,
    pub flush_sample_l2p_dirty_pages_max: u64,
    pub flush_sample_rc_drained_deltas: u64,
    pub flush_sample_rc_drained_deltas_max: u64,
    pub flush_sample_rc_fresh_pages: u64,
    pub flush_sample_rc_fresh_pages_max: u64,
    pub flush_sample_rc_staged_pages: u64,
    pub flush_sample_rc_staged_pages_max: u64,
    pub flush_sample_lock_us: u64,
    pub flush_sample_lock_max_us: u64,
    pub flush_sample_l2p_walk_us: u64,
    pub flush_sample_l2p_walk_max_us: u64,
    pub flush_sample_rc_drain_us: u64,
    pub flush_sample_rc_drain_max_us: u64,
    pub flush_rc_fold_lock_wait_us: u64,
    pub flush_rc_fold_lock_wait_max_us: u64,
    pub flush_rc_fold_service_us: u64,
    pub flush_rc_fold_service_max_us: u64,
    pub flush_rc_stream_calls: u64,
    pub flush_rc_stream_pages: u64,
    pub flush_rc_stream_service_us: u64,
    pub flush_rc_stream_max_chunk_us: u64,
    pub flush_rc_stream_max_chunk_pages: u64,
    pub flush_rc_delta_shadow_runs: u64,
    pub flush_rc_delta_shadow_records: u64,
    pub flush_rc_delta_shadow_pages: u64,
    pub flush_rc_delta_shadow_payload_bytes: u64,
    pub flush_rc_delta_shadow_encode_us: u64,
    pub flush_rc_delta_shadow_encode_max_us: u64,
    pub flush_rc_delta_shadow_verify_us: u64,
    pub flush_rc_delta_shadow_verify_max_us: u64,
    pub flush_rc_delta_shadow_errors: u64,
    /// v27 L3 durable delta-run segments (authoritative persist path).
    pub flush_rc_segment_appends: u64,
    pub flush_rc_segment_pages: u64,
    pub flush_rc_segment_bytes: u64,
    pub flush_rc_segment_dir_pages: u64,
    pub flush_rc_segment_overlay_entries_max: u64,
    pub flush_rc_segment_condenses: u64,
    pub flush_rc_condense_deferred_headroom: u64,
    pub rc_read_underflow_floored_total: u64,
    pub rc_mutation_underflow_clamped_total: u64,
    pub rc_staged_overlay_hits_total: u64,
    pub rc_drainer_cycles: u64,
    pub rc_drainer_drained_entries: u64,
    pub rc_drainer_pages_built: u64,
    pub rc_drainer_cycle_us: u64,
    pub rc_drainer_cycle_max_us: u64,
    pub rc_drainer_overlay_size_max_pages: u64,
    pub rc_drainer_checkpoint_wait_us: u64,
    pub rc_drainer_checkpoint_wait_max_us: u64,
    pub rc_drainer_backpressure_fallbacks: u64,
    pub rc_drainer_pool_refills: u64,
    pub rc_drainer_wakes: u64,
    pub rc_drainer_preempts: u64,
    pub flush_io_us: u64,
    pub flush_io_max_us: u64,
    pub flush_io_seal_us: u64,
    pub flush_io_seal_max_us: u64,
    pub flush_io_page_write_us: u64,
    pub flush_io_page_write_max_us: u64,
    pub flush_io_rc_meta_us: u64,
    pub flush_io_rc_meta_max_us: u64,
    pub flush_io_sync_us: u64,
    pub flush_io_sync_max_us: u64,
    pub flush_manifest_us: u64,
    pub flush_manifest_max_us: u64,
    pub flush_manifest_stage_us: u64,
    pub flush_manifest_stage_max_us: u64,
    pub flush_manifest_publish_us: u64,
    pub flush_manifest_publish_max_us: u64,
    pub flush_manifest_cleanup_us: u64,
    pub flush_manifest_cleanup_max_us: u64,
    pub flush_publish_barrier_wait_us: u64,
    pub flush_publish_barrier_wait_max_us: u64,
    pub flush_install_us: u64,
    pub flush_install_max_us: u64,
    pub flush_reclaim_us: u64,
    pub flush_reclaim_max_us: u64,
    pub flush_pages_written: u64,
    pub flush_io_bytes_total: u64,
    pub flush_reclaim_budget_pages: u64,
    pub flush_reclaim_selected_pages: u64,
    pub flush_reclaim_reclaimed_pages: u64,
    pub flush_reclaim_blocked_pages: u64,
    pub async_reclaim_cycles: u64,
    pub async_reclaim_selected_pages: u64,
    pub async_reclaim_reclaimed_pages: u64,
    pub async_reclaim_cycle_us: u64,
    pub async_reclaim_cycle_max_us: u64,
    // metadb Lineage GC head-advance attribution ([[no-refcount-hot-path]]
    // rc-neutral mode). Surfaces WHY FreePbas stops being emitted under sustained
    // overwrite: `skipped_rc` (a dead record's PBA still has rc>0, bailing
    // the whole head segment) vs `skipped_snap` / `skipped_descendant`.
    // `blocked_rc0_pbas` is the rc==0 reclaim debt stuck behind those rc>0
    // siblings — the quantity Fix B targets.
    pub lineage_gc_head_advanced: u64,
    pub lineage_gc_head_dead_pbas: u64,
    pub lineage_gc_head_skipped_snap: u64,
    pub lineage_gc_head_skipped_descendant: u64,
    pub lineage_gc_head_skipped_rc: u64,
    pub lineage_gc_head_blocked_rc0_pbas: u64,
    // Under `lineage_gc_drop_dedup_shared`, rc>0 (dedup-membership) records
    // dropped so the head advances past them. Rising with `*_advanced` =
    // reclaim-lag fix working.
    pub lineage_gc_head_dropped_dedup_shared: u64,
    pub meta_io_write_calls: u64,
    pub meta_io_write_ops: u64,
    pub meta_io_write_bytes: u64,
    pub meta_io_write_us: u64,
    pub meta_io_write_max_us: u64,
    pub meta_io_write_batch_ops_max: u64,
    pub meta_io_write_batch_bytes_max: u64,
    pub meta_io_read_calls: u64,
    pub meta_io_read_ops: u64,
    pub meta_io_read_bytes: u64,
    pub meta_io_read_us: u64,
    pub meta_io_read_max_us: u64,
    pub meta_io_read_batch_ops_max: u64,
    pub meta_io_fsync_calls: u64,
    pub meta_io_fsync_us: u64,
    pub meta_io_fsync_max_us: u64,
    pub meta_io_write_uring_lock_acquires: u64,
    pub meta_io_write_uring_lock_wait_us: u64,
    pub meta_io_write_uring_lock_wait_max_us: u64,
    pub io_submitter_iterations: u64,
    pub io_submitter_sqes_submitted: u64,
    pub io_submitter_channel_pending_max: u64,
    pub io_submitter_submit_batch_size_max: u64,
    pub io_submitter_inflight_max: u64,
    pub io_submitter_bg_deferred: u64,
    pub io_submitter_bg_inflight_max: u64,
    pub io_submitter_bg_deferred_max: u64,
    pub l2p_writeback_cycles: u64,
    pub l2p_writeback_cycles_with_work: u64,
    pub l2p_writeback_shards_flushed: u64,
    pub l2p_writeback_pages_promoted: u64,
    pub l2p_writeback_pages_kept_dirty: u64,
    pub l2p_writeback_pages_written: u64,
    pub l2p_writeback_io_bytes_total: u64,
    pub l2p_writeback_seal_us: u64,
    pub l2p_writeback_seal_max_us: u64,
    pub l2p_writeback_io_us: u64,
    pub l2p_writeback_io_max_us: u64,
    pub l2p_writeback_install_us: u64,
    pub l2p_writeback_install_max_us: u64,
    pub l2p_writeback_errors: u64,
    pub l2p_writeback_target_skips: u64,
    pub commit_ops_per_tx_max: u64,
    // Diagnostic in-memory growth counters. Each is a `len()` of an
    // unbounded structure that should drain regularly; runaway growth
    // here is the signature of a stuck consumer / reclaim path.
    pub pending_dispatch: u64,
    pub pending_deferred_free: u64,
    pub pending_dedup_lane_queue: u64,
    pub pending_l2p_apply_queue: u64,
    pub pending_l2p_private_pages: u64,
    pub pending_l2p_retired_pages: u64,
    pub pending_l2p_pagebuf_total: u64,
    pub pending_l2p_pagebuf_dirty: u64,
    pub pending_rc_apply_queue: u64,
    pub pending_rc_private_pages: u64,
    pub pending_rc_retired_pages: u64,
    pub pending_rc_pagebuf_total: u64,
    pub pending_rc_pagebuf_dirty: u64,
}

mod delta;
mod from_metadb;

#[cfg(test)]
mod tests {
    use super::MetaMemorySnapshot;

    #[test]
    fn checkpoint_phase_lanes_map_serialize_and_stay_gauges_in_delta() {
        let meta = onyx_metadb::MetaMetricsSnapshot {
            checkpoint_sync_bfg: 41,
            checkpoint_sync_kind: 1,
            checkpoint_sync_phase: 6,
            checkpoint_sync_transition_seq: 99,
            checkpoint_sync_started_unix_us: 1_700_000_000_000_000,
            checkpoint_sync_phase_started_unix_us: 1_700_000_001_000_000,
            checkpoint_quiesce_bfg: 42,
            checkpoint_quiesce_phase: 2,
            checkpoint_quiesce_transition_seq: 12,
            checkpoint_quiesce_started_unix_us: 1_700_000_000_500_000,
            checkpoint_quiesce_phase_started_unix_us: 1_700_000_001_500_000,
            ..onyx_metadb::MetaMetricsSnapshot::default()
        };
        let current = MetaMemorySnapshot::from_metadb(
            0,
            0,
            0,
            onyx_metadb::dedup::TierSizes {
                l0_distinct_fps: 0,
                l0_approx_bytes: 0,
                l1_entries: 0,
            },
            onyx_metadb::PageCacheStats::default(),
            meta,
            onyx_metadb::PendingState::default(),
        );
        let earlier = MetaMemorySnapshot {
            checkpoint_sync_bfg: 40,
            checkpoint_sync_kind: 1,
            checkpoint_sync_phase: 4,
            checkpoint_sync_transition_seq: 90,
            checkpoint_sync_started_unix_us: 1_699_999_900_000_000,
            checkpoint_sync_phase_started_unix_us: 1_699_999_901_000_000,
            checkpoint_quiesce_bfg: 41,
            checkpoint_quiesce_phase: 1,
            checkpoint_quiesce_transition_seq: 10,
            checkpoint_quiesce_started_unix_us: 1_699_999_900_500_000,
            checkpoint_quiesce_phase_started_unix_us: 1_699_999_901_500_000,
            ..MetaMemorySnapshot::default()
        };

        let delta = current.saturating_sub(&earlier);
        assert_eq!(delta.checkpoint_sync_bfg, 41);
        assert_eq!(delta.checkpoint_sync_kind, 1);
        assert_eq!(delta.checkpoint_sync_phase, 6);
        assert_eq!(delta.checkpoint_sync_transition_seq, 99);
        assert_eq!(delta.checkpoint_sync_started_unix_us, 1_700_000_000_000_000);
        assert_eq!(
            delta.checkpoint_sync_phase_started_unix_us,
            1_700_000_001_000_000
        );
        assert_eq!(delta.checkpoint_quiesce_bfg, 42);
        assert_eq!(delta.checkpoint_quiesce_phase, 2);
        assert_eq!(delta.checkpoint_quiesce_transition_seq, 12);

        let json = serde_json::to_value(&current).unwrap();
        assert_eq!(json["checkpoint_sync_bfg"].as_u64(), Some(41));
        assert_eq!(json["checkpoint_sync_kind"].as_u64(), Some(1));
        assert_eq!(json["checkpoint_sync_phase"].as_u64(), Some(6));
        assert_eq!(json["checkpoint_sync_transition_seq"].as_u64(), Some(99));
        assert_eq!(
            json["checkpoint_sync_phase_started_unix_us"].as_u64(),
            Some(1_700_000_001_000_000)
        );
        assert_eq!(json["checkpoint_quiesce_bfg"].as_u64(), Some(42));
        assert_eq!(json["checkpoint_quiesce_phase"].as_u64(), Some(2));
        assert_eq!(json["checkpoint_quiesce_transition_seq"].as_u64(), Some(12));
    }

    #[test]
    fn bfg_admission_wait_metrics_serialize_and_delta() {
        let earlier = MetaMemorySnapshot {
            commit_bfg_admission_wait_us: 30,
            commit_bfg_admission_wait_max_us: 20,
            ..MetaMemorySnapshot::default()
        };
        let current = MetaMemorySnapshot {
            commit_bfg_admission_wait_us: 75,
            commit_bfg_admission_wait_max_us: 40,
            ..MetaMemorySnapshot::default()
        };

        let delta = current.saturating_sub(&earlier);
        assert_eq!(delta.commit_bfg_admission_wait_us, 45);
        assert_eq!(delta.commit_bfg_admission_wait_max_us, 40);

        let json = serde_json::to_value(&current).unwrap();
        assert_eq!(json["commit_bfg_admission_wait_us"].as_u64(), Some(75));
        assert_eq!(json["commit_bfg_admission_wait_max_us"].as_u64(), Some(40));
    }

    #[test]
    fn rc_reserved_hold_metrics_map_serialize_and_delta() {
        let meta = onyx_metadb::MetaMetricsSnapshot {
            rc_apply_lane_reserved_hold_us: 175,
            rc_apply_lane_reserved_hold_max_us: 90,
            rc_apply_lane_reserved_hold_active: 3,
            rc_apply_lane_reserved_hold_active_max: 7,
            ..onyx_metadb::MetaMetricsSnapshot::default()
        };
        let current = MetaMemorySnapshot::from_metadb(
            0,
            0,
            0,
            onyx_metadb::dedup::TierSizes {
                l0_distinct_fps: 0,
                l0_approx_bytes: 0,
                l1_entries: 0,
            },
            onyx_metadb::PageCacheStats::default(),
            meta,
            onyx_metadb::PendingState::default(),
        );

        assert_eq!(current.rc_apply_lane_reserved_hold_us, 175);
        assert_eq!(current.rc_apply_lane_reserved_hold_max_us, 90);
        assert_eq!(current.rc_apply_lane_reserved_hold_active, 3);
        assert_eq!(current.rc_apply_lane_reserved_hold_active_max, 7);

        let earlier = MetaMemorySnapshot {
            rc_apply_lane_reserved_hold_us: 50,
            rc_apply_lane_reserved_hold_max_us: 80,
            rc_apply_lane_reserved_hold_active: 1,
            rc_apply_lane_reserved_hold_active_max: 6,
            ..MetaMemorySnapshot::default()
        };
        let delta = current.saturating_sub(&earlier);
        assert_eq!(delta.rc_apply_lane_reserved_hold_us, 125);
        assert_eq!(delta.rc_apply_lane_reserved_hold_max_us, 90);
        assert_eq!(delta.rc_apply_lane_reserved_hold_active, 3);
        assert_eq!(delta.rc_apply_lane_reserved_hold_active_max, 7);

        let json = serde_json::to_value(&current).unwrap();
        assert_eq!(json["rc_apply_lane_reserved_hold_us"].as_u64(), Some(175));
        assert_eq!(
            json["rc_apply_lane_reserved_hold_max_us"].as_u64(),
            Some(90)
        );
        assert_eq!(json["rc_apply_lane_reserved_hold_active"].as_u64(), Some(3));
        assert_eq!(
            json["rc_apply_lane_reserved_hold_active_max"].as_u64(),
            Some(7)
        );
    }

    #[test]
    fn rc_reserved_hold_metrics_reach_status_json_and_text() {
        let status = crate::metrics::EngineStatusSnapshot {
            metadb_memory: Some(MetaMemorySnapshot {
                rc_apply_lane_reserved_hold_us: 175,
                rc_apply_lane_reserved_hold_max_us: 90,
                rc_apply_lane_reserved_hold_active: 3,
                rc_apply_lane_reserved_hold_active_max: 7,
                ..MetaMemorySnapshot::default()
            }),
            ..crate::metrics::EngineStatusSnapshot::default()
        };

        let json = serde_json::to_value(&status).unwrap();
        let meta = &json["metadb_memory"];
        assert_eq!(meta["rc_apply_lane_reserved_hold_us"].as_u64(), Some(175));
        assert_eq!(
            meta["rc_apply_lane_reserved_hold_max_us"].as_u64(),
            Some(90)
        );
        assert_eq!(meta["rc_apply_lane_reserved_hold_active"].as_u64(), Some(3));
        assert_eq!(
            meta["rc_apply_lane_reserved_hold_active_max"].as_u64(),
            Some(7)
        );

        let text = status.render_text();
        assert!(text.contains(
            "reserved_hold_us=175 reserved_hold_max_us=90 reserved_hold_active=3 \
             reserved_hold_active_max=7"
        ));
    }
}
