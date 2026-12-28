use std::sync::atomic::{AtomicU64, Ordering};

use serde::{Deserialize, Serialize};

use super::*;

impl EngineMetrics {
    pub fn snapshot(&self) -> EngineMetricsSnapshot {
        let load = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        EngineMetricsSnapshot {
            uptime_secs: self.started_at.elapsed().as_secs(),
            volume_create_ops: load(&self.volume_create_ops),
            volume_delete_ops: load(&self.volume_delete_ops),
            volume_open_ops: load(&self.volume_open_ops),
            volume_read_ops: load(&self.volume_read_ops),
            volume_read_bytes: load(&self.volume_read_bytes),
            volume_read_total_ns: load(&self.volume_read_total_ns),
            ublk_read_queue_wait_ns: load(&self.ublk_read_queue_wait_ns),
            ublk_read_worker_ns: load(&self.ublk_read_worker_ns),
            ublk_read_completion_wait_ns: load(&self.ublk_read_completion_wait_ns),
            ublk_completion_drain_eventfd_calls: load(&self.ublk_completion_drain_eventfd_calls),
            ublk_completion_drain_eventfd_items: load(&self.ublk_completion_drain_eventfd_items),
            ublk_completion_drain_eventfd_wait_ns: load(&self.ublk_completion_drain_eventfd_wait_ns),
            ublk_completion_drain_opportunistic_calls: load(
                &self.ublk_completion_drain_opportunistic_calls,
            ),
            ublk_completion_drain_opportunistic_items: load(
                &self.ublk_completion_drain_opportunistic_items,
            ),
            ublk_completion_drain_opportunistic_wait_ns: load(
                &self.ublk_completion_drain_opportunistic_wait_ns,
            ),
            volume_partial_read_ops: load(&self.volume_partial_read_ops),
            volume_write_ops: load(&self.volume_write_ops),
            volume_write_bytes: load(&self.volume_write_bytes),
            volume_write_total_ns: load(&self.volume_write_total_ns),
            ublk_write_queue_wait_ns: load(&self.ublk_write_queue_wait_ns),
            ublk_write_worker_ns: load(&self.ublk_write_worker_ns),
            ublk_write_completion_wait_ns: load(&self.ublk_write_completion_wait_ns),
            ublk_write_queue_wait_latency_buckets: load_latency_buckets(
                &self.ublk_write_queue_wait_latency_buckets,
            ),
            ublk_write_worker_latency_buckets: load_latency_buckets(
                &self.ublk_write_worker_latency_buckets,
            ),
            ublk_write_completion_wait_latency_buckets: load_latency_buckets(
                &self.ublk_write_completion_wait_latency_buckets,
            ),
            volume_partial_write_ops: load(&self.volume_partial_write_ops),
            foreground_io_outstanding: load(&self.foreground_io_outstanding),
            zone_write_dispatches: load(&self.zone_write_dispatches),
            zone_submit_write_ns: load(&self.zone_submit_write_ns),
            zone_worker_write_ns: load(&self.zone_worker_write_ns),
            zone_write_split_ops: load(&self.zone_write_split_ops),
            zone_write_lbas: load(&self.zone_write_lbas),
            zone_read_dispatches: load(&self.zone_read_dispatches),
            buffer_appends: load(&self.buffer_appends),
            buffer_append_bytes: load(&self.buffer_append_bytes),
            buffer_log_bytes: load(&self.buffer_log_bytes),
            buffer_log_compressed_entries: load(&self.buffer_log_compressed_entries),
            buffer_write_ops: load(&self.buffer_write_ops),
            buffer_write_bytes: load(&self.buffer_write_bytes),
            buffer_append_total_ns: load(&self.buffer_append_total_ns),
            buffer_append_prepare_ns: load(&self.buffer_append_prepare_ns),
            buffer_append_order_wait_ns: load(&self.buffer_append_order_wait_ns),
            buffer_append_order_hold_ns: load(&self.buffer_append_order_hold_ns),
            buffer_append_order_wait_max_ns: load(&self.buffer_append_order_wait_max_ns),
            buffer_append_order_hold_max_ns: load(&self.buffer_append_order_hold_max_ns),
            buffer_append_detail_samples: load(&self.buffer_append_detail_samples),
            buffer_append_detail_backpressure_skips: load(
                &self.buffer_append_detail_backpressure_skips,
            ),
            buffer_append_reserve_ns: load(&self.buffer_append_reserve_ns),
            buffer_append_reserve_ring_lock_ns: load(&self.buffer_append_reserve_ring_lock_ns),
            buffer_append_reserve_frontier_lock_ns: load(
                &self.buffer_append_reserve_frontier_lock_ns,
            ),
            buffer_append_reserve_ring_relock_ns: load(
                &self.buffer_append_reserve_ring_relock_ns,
            ),
            buffer_append_supersede_scan_ns: load(&self.buffer_append_supersede_scan_ns),
            buffer_append_index_publish_ns: load(&self.buffer_append_index_publish_ns),
            buffer_append_ring_publish_ns: load(&self.buffer_append_ring_publish_ns),
            buffer_append_cache_publish_ns: load(&self.buffer_append_cache_publish_ns),
            buffer_append_stage_window_wait_ns: load(&self.buffer_append_stage_window_wait_ns),
            buffer_append_stage_window_wait_events: load(
                &self.buffer_append_stage_window_wait_events,
            ),
            buffer_append_stage_turn_wait_ns: load(&self.buffer_append_stage_turn_wait_ns),
            buffer_append_stage_send_ns: load(&self.buffer_append_stage_send_ns),
            buffer_stage_reorder_out_of_order: load(&self.buffer_stage_reorder_out_of_order),
            buffer_stage_reorder_current: load(&self.buffer_stage_reorder_current),
            buffer_stage_reorder_max: load(&self.buffer_stage_reorder_max),
            buffer_stage_reorder_max_distance: load(&self.buffer_stage_reorder_max_distance),
            buffer_stage_reorder_gap_events: load(&self.buffer_stage_reorder_gap_events),
            buffer_stage_reorder_gap_wait_ns: load(&self.buffer_stage_reorder_gap_wait_ns),
            buffer_stage_reorder_duplicate: load(&self.buffer_stage_reorder_duplicate),
            buffer_stage_reorder_stale: load(&self.buffer_stage_reorder_stale),
            buffer_stage_reorder_faults: load(&self.buffer_stage_reorder_faults),
            buffer_append_log_write_ns: load(&self.buffer_append_log_write_ns),
            buffer_append_wait_durable_ns: load(&self.buffer_append_wait_durable_ns),
            buffer_append_prepare_latency_buckets: load_latency_buckets(
                &self.buffer_append_prepare_latency_buckets,
            ),
            buffer_append_order_wait_latency_buckets: load_latency_buckets(
                &self.buffer_append_order_wait_latency_buckets,
            ),
            buffer_append_order_hold_latency_buckets: load_latency_buckets(
                &self.buffer_append_order_hold_latency_buckets,
            ),
            buffer_append_wait_durable_latency_buckets: load_latency_buckets(
                &self.buffer_append_wait_durable_latency_buckets,
            ),
            buffer_append_wait_durable_fine_latency_buckets: self
                .buffer_append_wait_durable_fine_latency
                .snapshot(),
            buffer_append_wait_durable_foreground_fine_latency_buckets: self
                .buffer_append_wait_durable_foreground_fine_latency
                .snapshot(),
            buffer_sync_batches: load(&self.buffer_sync_batches),
            buffer_sync_flushes: load(&self.buffer_sync_flushes),
            buffer_lv2_checkpoint_skipped_epochs: load(&self.buffer_lv2_checkpoint_skipped_epochs),
            buffer_sync_batch_ns: load(&self.buffer_sync_batch_ns),
            buffer_sync_sleep_ns: load(&self.buffer_sync_sleep_ns),
            buffer_sync_epochs_committed: load(&self.buffer_sync_epochs_committed),
            buffer_sync_entries: load(&self.buffer_sync_entries),
            buffer_sync_bytes: load(&self.buffer_sync_bytes),
            buffer_sync_entries_max: load(&self.buffer_sync_entries_max),
            buffer_sync_bytes_max: load(&self.buffer_sync_bytes_max),
            buffer_lv2_latency_bucket_upper_bounds_ns: fine_latency_bucket_upper_bounds_ns(),
            buffer_lv2_staging_queue_latency_buckets: self
                .buffer_lv2_staging_queue_latency
                .snapshot(),
            buffer_lv2_prepared_queue_latency_buckets: self
                .buffer_lv2_prepared_queue_latency
                .snapshot(),
            buffer_lv2_group_collect_latency_buckets: self
                .buffer_lv2_group_collect_latency
                .snapshot(),
            buffer_lv2_payload_write_latency_buckets: self
                .buffer_lv2_payload_write_latency
                .snapshot(),
            buffer_lv2_checkpoint_write_latency_buckets: self
                .buffer_lv2_checkpoint_write_latency
                .snapshot(),
            buffer_lv2_root_flush_latency_buckets: self.buffer_lv2_root_flush_latency.snapshot(),
            buffer_lv2_written_queue_latency_buckets: self
                .buffer_lv2_written_queue_latency
                .snapshot(),
            buffer_lv2_written_to_durable_latency_buckets: self
                .buffer_lv2_written_to_durable_latency
                .snapshot(),
            buffer_lv2_entry_write_latency_buckets: self
                .buffer_lv2_entry_write_latency
                .snapshot(),
            buffer_lv2_staged_to_durable_latency_buckets: self
                .buffer_lv2_staged_to_durable_latency
                .snapshot(),
            buffer_lv2_watermark_dispatch_latency_buckets: self
                .buffer_lv2_watermark_dispatch_latency
                .snapshot(),
            buffer_lv2_payload_profile_samples: load(&self.buffer_lv2_payload_profile_samples),
            buffer_lv2_payload_profile_wall_ns: load(&self.buffer_lv2_payload_profile_wall_ns),
            buffer_lv2_payload_profile_cpu_ns: load(&self.buffer_lv2_payload_profile_cpu_ns),
            buffer_lv2_payload_profile_offcpu_ns: load(&self.buffer_lv2_payload_profile_offcpu_ns),
            buffer_lv2_payload_profile_wall_max_ns: load(
                &self.buffer_lv2_payload_profile_wall_max_ns,
            ),
            buffer_lv2_payload_profile_cpu_max_ns: load(
                &self.buffer_lv2_payload_profile_cpu_max_ns,
            ),
            buffer_lv2_payload_profile_offcpu_max_ns: load(
                &self.buffer_lv2_payload_profile_offcpu_max_ns,
            ),
            buffer_lv2_prepare_threads: load(&self.buffer_lv2_prepare_threads),
            buffer_lv2_prepare_idle_ns: load(&self.buffer_lv2_prepare_idle_ns),
            buffer_lv2_prepare_build_ns: load(&self.buffer_lv2_prepare_build_ns),
            buffer_lv2_prepare_send_block_ns: load(&self.buffer_lv2_prepare_send_block_ns),
            buffer_lv2_prepare_batches: load(&self.buffer_lv2_prepare_batches),
            buffer_lv2_lane_threads: load(&self.buffer_lv2_lane_threads),
            buffer_lv2_lane_idle_ns: load(&self.buffer_lv2_lane_idle_ns),
            buffer_lv2_lane_collect_ns: load(&self.buffer_lv2_lane_collect_ns),
            buffer_lv2_lane_opsbuild_ns: load(&self.buffer_lv2_lane_opsbuild_ns),
            buffer_lv2_lane_write_ns: load(&self.buffer_lv2_lane_write_ns),
            buffer_lv2_lane_send_block_ns: load(&self.buffer_lv2_lane_send_block_ns),
            buffer_lv2_lane_epochs: load(&self.buffer_lv2_lane_epochs),
            buffer_lv2_coord_idle_ns: load(&self.buffer_lv2_coord_idle_ns),
            buffer_lv2_coord_ckpt_encode_ns: load(&self.buffer_lv2_coord_ckpt_encode_ns),
            buffer_lv2_coord_ckpt_write_ns: load(&self.buffer_lv2_coord_ckpt_write_ns),
            buffer_lv2_coord_flush_ns: load(&self.buffer_lv2_coord_flush_ns),
            buffer_lv2_coord_publish_ns: load(&self.buffer_lv2_coord_publish_ns),
            buffer_lv2_coord_busy_max_ns: load(&self.buffer_lv2_coord_busy_max_ns),
            buffer_lv2_coord_epochs: load(&self.buffer_lv2_coord_epochs),
            buffer_backpressure_events: load(&self.buffer_backpressure_events),
            buffer_backpressure_wait_ns: load(&self.buffer_backpressure_wait_ns),
            buffer_throttle_count: load(&self.buffer_throttle_count),
            buffer_throttle_us_total: load(&self.buffer_throttle_us_total),
            buffer_throttle_us_max: load(&self.buffer_throttle_us_max),
            buffer_backend_debt_throttle_count: load(&self.buffer_backend_debt_throttle_count),
            buffer_backend_debt_throttle_us_total: load(
                &self.buffer_backend_debt_throttle_us_total,
            ),
            buffer_backend_debt_throttle_us_max: load(&self.buffer_backend_debt_throttle_us_max),
            buffer_hydration_skipped_due_to_mem_limit: load(
                &self.buffer_hydration_skipped_due_to_mem_limit,
            ),
            buffer_hydration_head_bypass_count: load(&self.buffer_hydration_head_bypass_count),
            buffer_payload_cache_evict_entries: load(&self.buffer_payload_cache_evict_entries),
            buffer_payload_cache_evict_bytes: load(&self.buffer_payload_cache_evict_bytes),
            buffer_lookup_hits: load(&self.buffer_lookup_hits),
            buffer_lookup_misses: load(&self.buffer_lookup_misses),
            buffer_lookup_index_ns: load(&self.buffer_lookup_index_ns),
            buffer_lookup_hydrate_ns: load(&self.buffer_lookup_hydrate_ns),
            buffer_lookup_hydrate_ops: load(&self.buffer_lookup_hydrate_ops),
            buffer_coalesce_hydrate_ns: load(&self.buffer_coalesce_hydrate_ns),
            buffer_coalesce_hydrate_ops: load(&self.buffer_coalesce_hydrate_ops),
            buffer_coalesce_hydrate_entries: load(&self.buffer_coalesce_hydrate_entries),
            buffer_coalesce_hydrate_memory_entries: load(
                &self.buffer_coalesce_hydrate_memory_entries,
            ),
            buffer_coalesce_hydrate_disk_entries: load(&self.buffer_coalesce_hydrate_disk_entries),
            buffer_read_ops: load(&self.buffer_read_ops),
            buffer_read_bytes: load(&self.buffer_read_bytes),
            read_buffer_hits: load(&self.read_buffer_hits),
            read_lv3_hits: load(&self.read_lv3_hits),
            lv3_read_ops: load(&self.lv3_read_ops),
            lv3_read_compressed_bytes: load(&self.lv3_read_compressed_bytes),
            lv3_read_decompressed_bytes: load(&self.lv3_read_decompressed_bytes),
            read_pool_requests: load(&self.read_pool_requests),
            read_pool_batches: load(&self.read_pool_batches),
            read_pool_batch_ops: load(&self.read_pool_batch_ops),
            read_pool_queue_wait_ns: load(&self.read_pool_queue_wait_ns),
            read_pool_coalesce_wait_ns: load(&self.read_pool_coalesce_wait_ns),
            read_pool_alloc_ns: load(&self.read_pool_alloc_ns),
            read_pool_submit_wait_ns: load(&self.read_pool_submit_wait_ns),
            read_pool_decode_ns: load(&self.read_pool_decode_ns),
            read_pool_queue_wait_latency_buckets: load_latency_buckets(
                &self.read_pool_queue_wait_latency_buckets,
            ),
            read_pool_submit_wait_latency_buckets: load_latency_buckets(
                &self.read_pool_submit_wait_latency_buckets,
            ),
            read_pool_decode_latency_buckets: load_latency_buckets(
                &self.read_pool_decode_latency_buckets,
            ),
            read_pool_worker_requests: load_atomic_slice(&self.read_pool_worker_requests),
            read_pool_worker_batches: load_atomic_slice(&self.read_pool_worker_batches),
            read_pool_worker_queue_wait_ns: load_atomic_slice(&self.read_pool_worker_queue_wait_ns),
            read_pool_worker_submit_wait_ns: load_atomic_slice(
                &self.read_pool_worker_submit_wait_ns,
            ),
            read_pool_class: self
                .read_pool_class
                .iter()
                .map(|class| ReadPoolClassSnapshot {
                    requests: load(&class.requests),
                    batches: load(&class.batches),
                    queue_wait_ns: load(&class.queue_wait_ns),
                    queue_wait_latency_buckets: load_latency_buckets(
                        &class.queue_wait_latency_buckets,
                    ),
                    submit_wait_ns: load(&class.submit_wait_ns),
                    submit_batches: load(&class.submit_batches),
                    submit_wait_latency_buckets: load_latency_buckets(
                        &class.submit_wait_latency_buckets,
                    ),
                    decode_ns: load(&class.decode_ns),
                    coalesce_wait_ns: load(&class.coalesce_wait_ns),
                    worker_busy_ns: load(&class.worker_busy_ns),
                    queued: load(&class.queued),
                    queued_peak: load(&class.queued_peak),
                })
                .collect(),
            read_pool_purpose_requests: load_atomic_slice(&self.read_pool_purpose_requests),
            read_pool_worker_count: load(&self.read_pool_worker_count),
            read_pool_foreground_worker_count: load(&self.read_pool_foreground_worker_count),
            lv3_write_ops: load(&self.lv3_write_ops),
            lv3_write_compressed_bytes: load(&self.lv3_write_compressed_bytes),
            lv3_write_batch_calls: load(&self.lv3_write_batch_calls),
            lv3_write_batch_ops: load(&self.lv3_write_batch_ops),
            lv3_write_batch_bytes: load(&self.lv3_write_batch_bytes),
            lv3_write_batch_ns: load(&self.lv3_write_batch_ns),
            lv3_write_batch_ns_max: load(&self.lv3_write_batch_ns_max),
            lv3_write_batch_inflight: load(&self.lv3_write_batch_inflight),
            lv3_write_batch_inflight_max: load(&self.lv3_write_batch_inflight_max),
            lv3_write_slab_allocs: load(&self.lv3_write_slab_allocs),
            lv3_write_slab_bytes: load(&self.lv3_write_slab_bytes),
            mem_arena_takes: load(&self.mem_arena_takes),
            mem_arena_hits: load(&self.mem_arena_hits),
            mem_arena_grows: load(&self.mem_arena_grows),
            mem_arena_grow_bytes: load(&self.mem_arena_grow_bytes),
            mem_arena_overflow: load(&self.mem_arena_overflow),
            mem_arena_lv2_takes: load(&self.mem_arena_lv2_takes),
            mem_arena_lv2_hits: load(&self.mem_arena_lv2_hits),
            mem_arena_lv2_grows: load(&self.mem_arena_lv2_grows),
            mem_arena_lv2_grow_bytes: load(&self.mem_arena_lv2_grow_bytes),
            mem_arena_lv2_overflow: load(&self.mem_arena_lv2_overflow),
            mem_slab_zero_bytes: load(&self.mem_slab_zero_bytes),
            read_unmapped: load(&self.read_unmapped),
            read_crc_errors: load(&self.read_crc_errors),
            read_crc_errors_foreground: load(&self.read_crc_errors_foreground),
            dedup_verify_mismatches: load(&self.dedup_verify_mismatches),
            read_crc_errors_dedup_scanner: load(&self.read_crc_errors_dedup_scanner),
            lv3_units_repaired: load(&self.lv3_units_repaired),
            lv3_units_damaged: load(&self.lv3_units_damaged),
            lv3_units_reread: load(&self.lv3_units_reread),
            lv3_blocks_repaired: load(&self.lv3_blocks_repaired),
            lv3_blocks_not_repaired: load(&self.lv3_blocks_not_repaired),
            read_decompress_errors: load(&self.read_decompress_errors),
            read_submit_calls: load(&self.read_submit_calls),
            read_submit_total_ns: load(&self.read_submit_total_ns),
            read_submit_buffer_lookup_ns: load(&self.read_submit_buffer_lookup_ns),
            read_submit_meta_get_ns: load(&self.read_submit_meta_get_ns),
            read_submit_meta_query_ns: load(&self.read_submit_meta_query_ns),
            read_submit_meta_route_ns: load(&self.read_submit_meta_route_ns),
            read_submit_unit_io_ns: load(&self.read_submit_unit_io_ns),
            read_submit_unit_io_latency_buckets: load_latency_buckets(
                &self.read_submit_unit_io_latency_buckets,
            ),
            coalesce_runs: load(&self.coalesce_runs),
            coalesced_units: load(&self.coalesced_units),
            coalesced_lbas: load(&self.coalesced_lbas),
            coalesced_bytes: load(&self.coalesced_bytes),
            coalesce_superseded_entries: load(&self.coalesce_superseded_entries),
            coalesce_superseded_lbas: load(&self.coalesce_superseded_lbas),
            compress_units: load(&self.compress_units),
            compress_input_bytes: load(&self.compress_input_bytes),
            compress_output_bytes: load(&self.compress_output_bytes),
            compress_bypass_units: load(&self.compress_bypass_units),
            compress_bypass_bytes: load(&self.compress_bypass_bytes),
            compress_run_units: load(&self.compress_run_units),
            compress_run_lbas: load(&self.compress_run_lbas),
            compress_run_attempts: load(&self.compress_run_attempts),
            dedup_hits: load(&self.dedup_hits),
            dedup_misses: load(&self.dedup_misses),
            dedup_skipped_units: load(&self.dedup_skipped_units),
            dedup_hit_failures: load(&self.dedup_hit_failures),
            dedup_lookup_ops: load(&self.dedup_lookup_ops),
            dedup_lookup_ns: load(&self.dedup_lookup_ns),
            dedup_live_check_ops: load(&self.dedup_live_check_ops),
            dedup_live_check_ns: load(&self.dedup_live_check_ns),
            dedup_stale_index_entries: load(&self.dedup_stale_index_entries),
            dedup_stale_delete_ns: load(&self.dedup_stale_delete_ns),
            dedup_hit_commit_ops: load(&self.dedup_hit_commit_ops),
            dedup_hit_commit_ns: load(&self.dedup_hit_commit_ns),
            dedup_promotions_committed: load(&self.dedup_promotions_committed),
            dedup_promotions_failed: load(&self.dedup_promotions_failed),
            dedup_promote_skipped_inflight: load(&self.dedup_promote_skipped_inflight),
            dedup_cleanup_reconstruct_errors: load(&self.dedup_cleanup_reconstruct_errors),
            dedup_cleanup_delete_errors: load(&self.dedup_cleanup_delete_errors),
            flush_units_written: load(&self.flush_units_written),
            flush_unit_bytes: load(&self.flush_unit_bytes),
            flush_packed_slots_written: load(&self.flush_packed_slots_written),
            flush_packed_fragments_written: load(&self.flush_packed_fragments_written),
            flush_packed_bytes: load(&self.flush_packed_bytes),
            flush_stale_discards: load(&self.flush_stale_discards),
            flush_seq_rejects: load(&self.flush_seq_rejects),
            flush_errors: load(&self.flush_errors),
            flush_qos_mode: load(&self.flush_qos_mode),
            flush_qos_rate_bytes_per_sec: load(&self.flush_qos_rate_bytes_per_sec),
            flush_qos_foreground_bytes_per_sec: load(&self.flush_qos_foreground_bytes_per_sec),
            flush_qos_durable_p99_ns: load(&self.flush_qos_durable_p99_ns),
            flush_qos_logical_fill_pct: load(&self.flush_qos_logical_fill_pct),
            flush_qos_physical_fill_pct: load(&self.flush_qos_physical_fill_pct),
            flush_qos_payload_fill_pct: load(&self.flush_qos_payload_fill_pct),
            flush_qos_admitted_bytes: load(&self.flush_qos_admitted_bytes),
            flush_qos_wait_ns: load(&self.flush_qos_wait_ns),
            flush_qos_wait_events: load(&self.flush_qos_wait_events),
            flush_qos_wait_max_ns: load(&self.flush_qos_wait_max_ns),
            flush_qos_waiters: load(&self.flush_qos_waiters),
            flush_qos_waiters_max: load(&self.flush_qos_waiters_max),
            flush_qos_idle_bypasses: load(&self.flush_qos_idle_bypasses),
            flush_qos_emergency_bypasses: load(&self.flush_qos_emergency_bypasses),
            flush_qos_emergency_transitions: load(&self.flush_qos_emergency_transitions),
            flush_qos_rate_increases: load(&self.flush_qos_rate_increases),
            flush_qos_rate_decreases: load(&self.flush_qos_rate_decreases),
            flush_writer_total_ns: load(&self.flush_writer_total_ns),
            flush_writer_alloc_ns: load(&self.flush_writer_alloc_ns),
            flush_writer_alloc_aligned_ns: load(&self.flush_writer_alloc_aligned_ns),
            flush_writer_alloc_aligned_ops: load(&self.flush_writer_alloc_aligned_ops),
            flush_writer_alloc_unaligned_ns: load(&self.flush_writer_alloc_unaligned_ns),
            flush_writer_alloc_unaligned_ops: load(&self.flush_writer_alloc_unaligned_ops),
            flush_writer_alloc_reserve_miss_ns: load(&self.flush_writer_alloc_reserve_miss_ns),
            flush_writer_alloc_reserve_miss_ops: load(&self.flush_writer_alloc_reserve_miss_ops),
            flush_writer_stripe_groups_total: load(&self.flush_writer_stripe_groups_total),
            flush_writer_stripe_single_volume_groups: load(
                &self.flush_writer_stripe_single_volume_groups,
            ),
            flush_writer_io_ns: load(&self.flush_writer_io_ns),
            flush_writer_bufalloc_ns: load(&self.flush_writer_bufalloc_ns),
            flush_writer_bufzero_ns: load(&self.flush_writer_bufzero_ns),
            flush_writer_assemble_ns: load(&self.flush_writer_assemble_ns),
            flush_writer_submit_ns: load(&self.flush_writer_submit_ns),
            flush_writer_submit_ops_ns: load(&self.flush_writer_submit_ops_ns),
            flush_writer_submit_io_ns: load(&self.flush_writer_submit_io_ns),
            flush_writer_submit_rollback_ns: load(&self.flush_writer_submit_rollback_ns),
            flush_writer_submit_padding_ns: load(&self.flush_writer_submit_padding_ns),
            lv3_batch_enqueue_ns: load(&self.lv3_batch_enqueue_ns),
            lv3_batch_wait_ns: load(&self.lv3_batch_wait_ns),
            lv3_batch_wait_calls: load(&self.lv3_batch_wait_calls),
            lv3_batch_pickup_ns: load(&self.lv3_batch_pickup_ns),
            lv3_batch_window_ns: load(&self.lv3_batch_window_ns),
            lv3_batch_exec_queue_ns: load(&self.lv3_batch_exec_queue_ns),
            lv3_batch_exec_prep_ns: load(&self.lv3_batch_exec_prep_ns),
            lv3_batch_device_ns: load(&self.lv3_batch_device_ns),
            lv3_batch_reply_ns: load(&self.lv3_batch_reply_ns),
            lv3_batch_requests: load(&self.lv3_batch_requests),
            lv3_batch_bytes_at_dispatch: load(&self.lv3_batch_bytes_at_dispatch),
            lv3_batch_window_timeouts: load(&self.lv3_batch_window_timeouts),
            lv3_batch_target_hits: load(&self.lv3_batch_target_hits),
            lv3_batch_idle_dispatches: load(&self.lv3_batch_idle_dispatches),
            flush_writer_meta_ns: load(&self.flush_writer_meta_ns),
            flush_writer_meta_build_ns: load(&self.flush_writer_meta_build_ns),
            flush_writer_meta_commit_ns: load(&self.flush_writer_meta_commit_ns),
            flush_writer_meta_candidate_ns: load(&self.flush_writer_meta_candidate_ns),
            flush_writer_meta_repair_ns: load(&self.flush_writer_meta_repair_ns),
            flush_writer_meta_commits: load(&self.flush_writer_meta_commits),
            flush_writer_meta_lbas: load(&self.flush_writer_meta_lbas),
            flush_writer_meta_pt_commits: load(&self.flush_writer_meta_pt_commits),
            flush_writer_meta_pt_lbas: load(&self.flush_writer_meta_pt_lbas),
            flush_writer_meta_packed_commits: load(&self.flush_writer_meta_packed_commits),
            flush_writer_meta_packed_lbas: load(&self.flush_writer_meta_packed_lbas),
            flush_writer_cycles: load(&self.flush_writer_cycles),
            flush_writer_cycles_full: load(&self.flush_writer_cycles_full),
            flush_writer_cycles_partial: load(&self.flush_writer_cycles_partial),
            flush_writer_read_active_cycles: load(&self.flush_writer_read_active_cycles),
            flush_writer_drained_units: load(&self.flush_writer_drained_units),
            flush_writer_drained_units_max: load(&self.flush_writer_drained_units_max),
            flush_writer_rx_pending_max: load(&self.flush_writer_rx_pending_max),
            flush_writer_commit_send_ns: load(&self.flush_writer_commit_send_ns),
            flush_writer_commit_send_ops: load(&self.flush_writer_commit_send_ops),
            flush_writer_commit_send_len_max: load(&self.flush_writer_commit_send_len_max),
            flush_commit_worker_queue_wait_ns: load(&self.flush_commit_worker_queue_wait_ns),
            flush_commit_worker_aggregator_residence_ns: load(
                &self.flush_commit_worker_aggregator_residence_ns,
            ),
            flush_commit_worker_executor_queue_wait_ns: load(
                &self.flush_commit_worker_executor_queue_wait_ns,
            ),
            flush_commit_worker_executor_queue_wait_max_ns: load(
                &self.flush_commit_worker_executor_queue_wait_max_ns,
            ),
            flush_commit_executor_queue_depth: load(&self.flush_commit_executor_queue_depth),
            flush_commit_executor_queue_depth_max: load(
                &self.flush_commit_executor_queue_depth_max,
            ),
            flush_commit_executors_limit: load(&self.flush_commit_executors_limit),
            flush_commit_executors_active: load(&self.flush_commit_executors_active),
            flush_commit_executors_active_max: load(&self.flush_commit_executors_active_max),
            flush_commit_aggregator_seals_target: load(&self.flush_commit_aggregator_seals_target),
            flush_commit_aggregator_seals_capacity: load(
                &self.flush_commit_aggregator_seals_capacity,
            ),
            flush_commit_aggregator_seals_deadline: load(
                &self.flush_commit_aggregator_seals_deadline,
            ),
            flush_commit_aggregator_seals_adaptive_underfill: load(
                &self.flush_commit_aggregator_seals_adaptive_underfill,
            ),
            flush_commit_aggregator_seals_pressure: load(
                &self.flush_commit_aggregator_seals_pressure,
            ),
            flush_commit_aggregator_seals_shutdown: load(
                &self.flush_commit_aggregator_seals_shutdown,
            ),
            flush_commit_worker_service_batches: load(&self.flush_commit_worker_service_batches),
            flush_commit_worker_service_ns: load(&self.flush_commit_worker_service_ns),
            flush_commit_worker_jobs: load(&self.flush_commit_worker_jobs),
            flush_commit_worker_job_lbas: load(&self.flush_commit_worker_job_lbas),
            flush_commit_worker_drain_batches: load(&self.flush_commit_worker_drain_batches),
            flush_commit_worker_drain_jobs: load(&self.flush_commit_worker_drain_jobs),
            flush_commit_worker_drain_lbas: load(&self.flush_commit_worker_drain_lbas),
            flush_commit_worker_drain_jobs_max: load(&self.flush_commit_worker_drain_jobs_max),
            flush_commit_worker_drain_lbas_max: load(&self.flush_commit_worker_drain_lbas_max),
            flush_commit_worker_pipeline_issues: load(&self.flush_commit_worker_pipeline_issues),
            flush_commit_worker_pipeline_depth_max: load(
                &self.flush_commit_worker_pipeline_depth_max,
            ),
            flush_commit_worker_pipeline_block_drains: load(
                &self.flush_commit_worker_pipeline_block_drains,
            ),
            flush_commit_worker_pipeline_block_drain_ns: load(
                &self.flush_commit_worker_pipeline_block_drain_ns,
            ),
            flush_commit_worker_pipeline_opportunistic_drains: load(
                &self.flush_commit_worker_pipeline_opportunistic_drains,
            ),
            flush_stage_coalesce_send_ns: load(&self.flush_stage_coalesce_send_ns),
            flush_stage_coalesce_send_ops: load(&self.flush_stage_coalesce_send_ops),
            flush_stage_coalesce_send_len_sum: load(&self.flush_stage_coalesce_send_len_sum),
            flush_stage_coalesce_send_len_max: load(&self.flush_stage_coalesce_send_len_max),
            flush_stage_dedup_send_ns: load(&self.flush_stage_dedup_send_ns),
            flush_stage_dedup_send_ops: load(&self.flush_stage_dedup_send_ops),
            flush_stage_dedup_send_len_sum: load(&self.flush_stage_dedup_send_len_sum),
            flush_stage_dedup_send_len_max: load(&self.flush_stage_dedup_send_len_max),
            flush_stage_compress_send_ns: load(&self.flush_stage_compress_send_ns),
            flush_stage_compress_send_ops: load(&self.flush_stage_compress_send_ops),
            flush_stage_compress_send_len_sum: load(&self.flush_stage_compress_send_len_sum),
            flush_stage_compress_send_len_max: load(&self.flush_stage_compress_send_len_max),
            flush_coalesce_active_ns: load(&self.flush_coalesce_active_ns),
            flush_coalesce_idle_ns: load(&self.flush_coalesce_idle_ns),
            flush_coalesce_pending_ns: load(&self.flush_coalesce_pending_ns),
            flush_coalesce_pending_ops: load(&self.flush_coalesce_pending_ops),
            flush_coalesce_phase2_dedup_ns: load(&self.flush_coalesce_phase2_dedup_ns),
            flush_coalesce_phase3_sort_ns: load(&self.flush_coalesce_phase3_sort_ns),
            flush_coalesce_phase4_merge_ns: load(&self.flush_coalesce_phase4_merge_ns),
            flush_coalesce_walk_ns: load(&self.flush_coalesce_walk_ns),
            flush_coalesce_walk_calls: load(&self.flush_coalesce_walk_calls),
            flush_unit_age: self.flush_unit_age.snapshot(),
            front_wait: self.front_wait.snapshot(),
            flush_coalesce_walk_arcs: load(&self.flush_coalesce_walk_arcs),
            flush_coalesce_walk_stop_exhausted: load(&self.flush_coalesce_walk_stop_exhausted),
            flush_coalesce_walk_stop_budget: load(&self.flush_coalesce_walk_stop_budget),
            flush_coalesce_walk_undurable_debt_sum: load(
                &self.flush_coalesce_walk_undurable_debt_sum,
            ),
            flush_coalesce_admit_queued: load(&self.flush_coalesce_admit_queued),
            flush_coalesce_admit_skip_inflight: load(&self.flush_coalesce_admit_skip_inflight),
            flush_coalesce_admit_skip_seen: load(&self.flush_coalesce_admit_skip_seen),
            flush_coalesce_admit_skip_window: load(&self.flush_coalesce_admit_skip_window),
            flush_coalesce_admit_skip_other: load(&self.flush_coalesce_admit_skip_other),
            flush_coalesce_loop_ns: load(&self.flush_coalesce_loop_ns),
            flush_coalesce_loop_iters: load(&self.flush_coalesce_loop_iters),
            flush_dedup_worker_active_ns: load(&self.flush_dedup_worker_active_ns),
            flush_dedup_worker_idle_ns: load(&self.flush_dedup_worker_idle_ns),
            flush_dedup_worker_iters: load(&self.flush_dedup_worker_iters),
            flush_compress_worker_active_ns: load(&self.flush_compress_worker_active_ns),
            flush_compress_worker_idle_ns: load(&self.flush_compress_worker_idle_ns),
            flush_compress_raw_build_ns: load(&self.flush_compress_raw_build_ns),
            flush_compress_codec_ns: load(&self.flush_compress_codec_ns),
            flush_compress_crc_ns: load(&self.flush_compress_crc_ns),
            flush_commit_worker_rx_idle_ns: load(&self.flush_commit_worker_rx_idle_ns),
            flush_commit_worker_rx_idle_iters: load(&self.flush_commit_worker_rx_idle_iters),
            flush_writer_pt_batches: load(&self.flush_writer_pt_batches),
            flush_writer_pt_units: load(&self.flush_writer_pt_units),
            flush_writer_pt_lbas: load(&self.flush_writer_pt_lbas),
            flush_writer_pt_io_ops: load(&self.flush_writer_pt_io_ops),
            flush_writer_pt_mark_calls: load(&self.flush_writer_pt_mark_calls),
            flush_writer_pt_mark_lbas: load(&self.flush_writer_pt_mark_lbas),
            flush_writer_pt_units_max: load(&self.flush_writer_pt_units_max),
            flush_writer_pt_lbas_max: load(&self.flush_writer_pt_lbas_max),
            flush_writer_pt_io_ops_max: load(&self.flush_writer_pt_io_ops_max),
            flush_writer_pt_mark_calls_max: load(&self.flush_writer_pt_mark_calls_max),
            flush_writer_packed_batches: load(&self.flush_writer_packed_batches),
            flush_writer_packed_batch_slots: load(&self.flush_writer_packed_batch_slots),
            flush_writer_packed_batch_lbas: load(&self.flush_writer_packed_batch_lbas),
            flush_writer_packed_batch_io_ops: load(&self.flush_writer_packed_batch_io_ops),
            flush_writer_packed_mark_calls: load(&self.flush_writer_packed_mark_calls),
            flush_writer_packed_mark_lbas: load(&self.flush_writer_packed_mark_lbas),
            flush_writer_packed_batch_slots_max: load(&self.flush_writer_packed_batch_slots_max),
            flush_writer_packed_batch_lbas_max: load(&self.flush_writer_packed_batch_lbas_max),
            flush_writer_packed_batch_io_ops_max: load(&self.flush_writer_packed_batch_io_ops_max),
            flush_writer_packed_mark_calls_max: load(&self.flush_writer_packed_mark_calls_max),
            flush_writer_cleanup_ns: load(&self.flush_writer_cleanup_ns),
            flush_cleanup_thread_ns: load(&self.flush_cleanup_thread_ns),
            flush_cleanup_thread_batches: load(&self.flush_cleanup_thread_batches),
            flush_writer_dedup_index_ns: load(&self.flush_writer_dedup_index_ns),
            flush_writer_mark_flushed_ns: load(&self.flush_writer_mark_flushed_ns),
            flush_writer_precheck_live_pba_ops: load(&self.flush_writer_precheck_live_pba_ops),
            flush_writer_precheck_live_pba_ns: load(&self.flush_writer_precheck_live_pba_ns),
            flush_writer_precheck_live_pba_failures: load(
                &self.flush_writer_precheck_live_pba_failures,
            ),
            gc_cycles: load(&self.gc_cycles),
            gc_paused_cycles: load(&self.gc_paused_cycles),
            gc_candidates_found: load(&self.gc_candidates_found),
            gc_rewrite_attempts: load(&self.gc_rewrite_attempts),
            gc_blocks_rewritten: load(&self.gc_blocks_rewritten),
            gc_retired_blocks_reclaimed: load(&self.gc_retired_blocks_reclaimed),
            gc_compactable_dead_blocks: load(&self.gc_compactable_dead_blocks),
            gc_slot_evac_candidates: load(&self.gc_slot_evac_candidates),
            gc_slot_evac_blocks: load(&self.gc_slot_evac_blocks),
            gc_slot_evac_incomplete_skips: load(&self.gc_slot_evac_incomplete_skips),
            gc_slot_evac_cost_cap_skips: load(&self.gc_slot_evac_cost_cap_skips),
            gc_defrag_mode_active: load(&self.gc_defrag_mode_active),
            gc_defrag_targets_active: load(&self.gc_defrag_targets_active),
            gc_defrag_target_blocks: load(&self.gc_defrag_target_blocks),
            gc_defrag_windows_classified: load(&self.gc_defrag_windows_classified),
            gc_defrag_cycles: load(&self.gc_defrag_cycles),
            gc_defrag_retired_laps: load(&self.gc_defrag_retired_laps),
            gc_defrag_retired_windows_selected: load(&self.gc_defrag_retired_windows_selected),
            gc_defrag_scan_timeboxed: load(&self.gc_defrag_scan_timeboxed),
            gc_defrag_scan_lock_skipped: load(&self.gc_defrag_scan_lock_skipped),
            gc_defrag_walk_skipped: load(&self.gc_defrag_walk_skipped),
            gc_rewrite_ring_full_aborts: load(&self.gc_rewrite_ring_full_aborts),
            gc_defrag_targets_stale: load(&self.gc_defrag_targets_stale),
            gc_defrag_clusters_qualified: load(&self.gc_defrag_clusters_qualified),
            gc_defrag_clusters_rejected: load(&self.gc_defrag_clusters_rejected),
            gc_defrag_candidates: load(&self.gc_defrag_candidates),
            gc_defrag_blocks_selected: load(&self.gc_defrag_blocks_selected),
            gc_defrag_blocks_moved: load(&self.gc_defrag_blocks_moved),
            gc_defrag_segments_completed: load(&self.gc_defrag_segments_completed),
            gc_defrag_segments_cancelled: load(&self.gc_defrag_segments_cancelled),
            gc_defrag_dedup_hits_rejected: load(&self.gc_defrag_dedup_hits_rejected),
            allocator_free_extents: load(&self.allocator_free_extents),
            allocator_largest_free_run: load(&self.allocator_largest_free_run),
            allocator_stripe_capable_blocks: load(&self.allocator_stripe_capable_blocks),
            allocator_free_blocks_in_set: load(&self.allocator_free_blocks_in_set),
            allocator_stripe_reserve_blocks: load(&self.allocator_stripe_reserve_blocks),
            allocator_quarantine_target_blocks: load(&self.allocator_quarantine_target_blocks),
            allocator_quarantine_free_blocks: load(&self.allocator_quarantine_free_blocks),
            flush_writer_stripe_starved_batches: load(&self.flush_writer_stripe_starved_batches),
            flush_writer_group_aligned_ops: load(&self.flush_writer_group_aligned_ops),
            flush_writer_group_unaligned_ops: load(&self.flush_writer_group_unaligned_ops),
            flush_writer_group_short_extent_allocs: load(
                &self.flush_writer_group_short_extent_allocs,
            ),
            flush_writer_group_fallback_units: load(&self.flush_writer_group_fallback_units),
            flush_writer_group_unused_blocks: load(&self.flush_writer_group_unused_blocks),
            flush_writer_raw_split_units: load(&self.flush_writer_raw_split_units),
            flush_writer_raw_split_pieces: load(&self.flush_writer_raw_split_pieces),
            flush_writer_recut_units: load(&self.flush_writer_recut_units),
            flush_writer_recut_blocks_before: load(&self.flush_writer_recut_blocks_before),
            flush_writer_recut_blocks_after: load(&self.flush_writer_recut_blocks_after),
            gc_errors: load(&self.gc_errors),
            gc_reclaim_premature_free_averted: load(&self.gc_reclaim_premature_free_averted),
            gc_lineage_freed_blocks: load(&self.gc_lineage_freed_blocks),
            gc_lineage_idempotent_frees: load(&self.gc_lineage_idempotent_frees),
            pba_reclaim_stuck: load(&self.pba_reclaim_stuck),
            pba_blocks_retired: load(&self.pba_blocks_retired),
            gc_reclaim_grace_deferred: load(&self.gc_reclaim_grace_deferred),
            gc_reclaim_rc_rejected: load(&self.gc_reclaim_rc_rejected),
            gc_retired_blocks_depth: load(&self.gc_retired_blocks_depth),
            free_space_discards: load(&self.free_space_discards),
            free_space_discarded_blocks: load(&self.free_space_discarded_blocks),
            gc_reclaim_parallel_workers: load(&self.gc_reclaim_parallel_workers),
            gc_reclaim_parallel_passes: load(&self.gc_reclaim_parallel_passes),
            gc_reclaim_parallel_idle_passes: load(&self.gc_reclaim_parallel_idle_passes),
            gc_reclaim_parallel_blocks: load(&self.gc_reclaim_parallel_blocks),
            gc_reclaim_parallel_busy_ns: load(&self.gc_reclaim_parallel_busy_ns),
            heat_refresh_cycles: load(&self.heat_refresh_cycles),
            heat_refresh_lbas_scanned: load(&self.heat_refresh_lbas_scanned),
            heat_bumps: load(&self.heat_bumps),
            heat_sweeps_completed: load(&self.heat_sweeps_completed),
            heat_refresh_adaptive_cycles: load(&self.heat_refresh_adaptive_cycles),
            gc_heat_deferred_extents: load(&self.gc_heat_deferred_extents),
            gc_heat_confirmed_extents: load(&self.gc_heat_confirmed_extents),
            gc_heat_scans_skipped: load(&self.gc_heat_scans_skipped),
            gc_heat_force_confirm_passes: load(&self.gc_heat_force_confirm_passes),
            gc_heat_defer_suppressed: load(&self.gc_heat_defer_suppressed),
            gc_heat_cold_tail_pushed: load(&self.gc_heat_cold_tail_pushed),
            gc_heat_cold_tail_dropped: load(&self.gc_heat_cold_tail_dropped),
            dedup_rescan_cycles: load(&self.dedup_rescan_cycles),
            dedup_rescan_skipped_cycles: load(&self.dedup_rescan_skipped_cycles),
            dedup_rescan_blocks: load(&self.dedup_rescan_blocks),
            dedup_rescan_hits: load(&self.dedup_rescan_hits),
            dedup_rescan_misses: load(&self.dedup_rescan_misses),
            dedup_rescan_errors: load(&self.dedup_rescan_errors),
            dedup_cold_tail_blocks: load(&self.dedup_cold_tail_blocks),
            dedup_cold_tail_already_warm: load(&self.dedup_cold_tail_already_warm),
            dedup_cold_tail_errors: load(&self.dedup_cold_tail_errors),
            dedup_cold_tail_remaps: load(&self.dedup_cold_tail_remaps),
            dedup_cold_tail_drained: load(&self.dedup_cold_tail_drained),
            dedup_orphan_demoted: load(&self.dedup_orphan_demoted),
            dedup_orphan_retired: load(&self.dedup_orphan_retired),
            dedup_orphan_skipped_hot: load(&self.dedup_orphan_skipped_hot),
            dedup_orphan_laps: load(&self.dedup_orphan_laps),
            dedup_scrub_retired: load(&self.dedup_scrub_retired),
            dedup_ref_bitmap_published: load(&self.dedup_ref_bitmap_published),
            volume_discard_ops: load(&self.volume_discard_ops),
            volume_discard_lbas: load(&self.volume_discard_lbas),
            discard_blocks_freed: load(&self.discard_blocks_freed),
        }
    }
}

/// One read-pool request class (foreground / background) out of
/// `ReadPoolClassMetrics`. Kept nested so the two classes stay side by side in
/// metrics-json instead of becoming 24 prefixed scalars.
///
/// Mind the two normalisations: `queue_wait_ns` / `decode_ns` are per request,
/// `submit_wait_ns` / `coalesce_wait_ns` / `worker_busy_ns` are per batch
/// (divide by `submit_batches` / `batches`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadPoolClassSnapshot {
    pub requests: u64,
    pub batches: u64,
    pub queue_wait_ns: u64,
    pub queue_wait_latency_buckets: Vec<u64>,
    pub submit_wait_ns: u64,
    pub submit_batches: u64,
    pub submit_wait_latency_buckets: Vec<u64>,
    pub decode_ns: u64,
    pub coalesce_wait_ns: u64,
    pub worker_busy_ns: u64,
    pub queued: u64,
    pub queued_peak: u64,
}

impl ReadPoolClassSnapshot {
    fn saturating_sub(&self, earlier: &Self) -> Self {
        Self {
            requests: self.requests.saturating_sub(earlier.requests),
            batches: self.batches.saturating_sub(earlier.batches),
            queue_wait_ns: self.queue_wait_ns.saturating_sub(earlier.queue_wait_ns),
            queue_wait_latency_buckets: sub_latency_buckets(
                &self.queue_wait_latency_buckets,
                &earlier.queue_wait_latency_buckets,
            ),
            submit_wait_ns: self.submit_wait_ns.saturating_sub(earlier.submit_wait_ns),
            submit_batches: self.submit_batches.saturating_sub(earlier.submit_batches),
            submit_wait_latency_buckets: sub_latency_buckets(
                &self.submit_wait_latency_buckets,
                &earlier.submit_wait_latency_buckets,
            ),
            decode_ns: self.decode_ns.saturating_sub(earlier.decode_ns),
            coalesce_wait_ns: self
                .coalesce_wait_ns
                .saturating_sub(earlier.coalesce_wait_ns),
            worker_busy_ns: self.worker_busy_ns.saturating_sub(earlier.worker_busy_ns),
            // Live depth and its high-water mark are gauges: a delta carries the
            // later reading rather than subtracting two occupancies.
            queued: self.queued,
            queued_peak: self.queued_peak,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct EngineMetricsSnapshot {
    pub uptime_secs: u64,
    pub volume_create_ops: u64,
    pub volume_delete_ops: u64,
    pub volume_open_ops: u64,
    pub volume_read_ops: u64,
    pub volume_read_bytes: u64,
    pub volume_read_total_ns: u64,
    pub ublk_read_queue_wait_ns: u64,
    pub ublk_read_worker_ns: u64,
    pub ublk_read_completion_wait_ns: u64,
    #[serde(default)]
    pub ublk_completion_drain_eventfd_calls: u64,
    #[serde(default)]
    pub ublk_completion_drain_eventfd_items: u64,
    #[serde(default)]
    pub ublk_completion_drain_eventfd_wait_ns: u64,
    #[serde(default)]
    pub ublk_completion_drain_opportunistic_calls: u64,
    #[serde(default)]
    pub ublk_completion_drain_opportunistic_items: u64,
    #[serde(default)]
    pub ublk_completion_drain_opportunistic_wait_ns: u64,
    pub volume_partial_read_ops: u64,
    pub volume_write_ops: u64,
    pub volume_write_bytes: u64,
    pub volume_write_total_ns: u64,
    pub ublk_write_queue_wait_ns: u64,
    pub ublk_write_worker_ns: u64,
    pub ublk_write_completion_wait_ns: u64,
    pub ublk_write_queue_wait_latency_buckets: Vec<u64>,
    pub ublk_write_worker_latency_buckets: Vec<u64>,
    pub ublk_write_completion_wait_latency_buckets: Vec<u64>,
    pub volume_partial_write_ops: u64,
    #[serde(default)]
    pub foreground_io_outstanding: u64,
    pub zone_write_dispatches: u64,
    pub zone_submit_write_ns: u64,
    pub zone_worker_write_ns: u64,
    pub zone_write_split_ops: u64,
    pub zone_write_lbas: u64,
    pub zone_read_dispatches: u64,
    pub buffer_appends: u64,
    pub buffer_append_bytes: u64,
    pub buffer_log_bytes: u64,
    pub buffer_log_compressed_entries: u64,
    pub buffer_write_ops: u64,
    pub buffer_write_bytes: u64,
    pub buffer_append_total_ns: u64,
    pub buffer_append_prepare_ns: u64,
    #[serde(default)]
    pub buffer_append_order_wait_ns: u64,
    #[serde(default)]
    pub buffer_append_order_hold_ns: u64,
    #[serde(default)]
    pub buffer_append_order_wait_max_ns: u64,
    #[serde(default)]
    pub buffer_append_order_hold_max_ns: u64,
    #[serde(default)]
    pub buffer_append_detail_samples: u64,
    #[serde(default)]
    pub buffer_append_detail_backpressure_skips: u64,
    #[serde(default)]
    pub buffer_append_reserve_ns: u64,
    #[serde(default)]
    pub buffer_append_reserve_ring_lock_ns: u64,
    #[serde(default)]
    pub buffer_append_reserve_frontier_lock_ns: u64,
    #[serde(default)]
    pub buffer_append_reserve_ring_relock_ns: u64,
    #[serde(default)]
    pub buffer_append_supersede_scan_ns: u64,
    #[serde(default)]
    pub buffer_append_index_publish_ns: u64,
    #[serde(default)]
    pub buffer_append_ring_publish_ns: u64,
    #[serde(default)]
    pub buffer_append_cache_publish_ns: u64,
    #[serde(default)]
    pub buffer_append_stage_window_wait_ns: u64,
    #[serde(default)]
    pub buffer_append_stage_window_wait_events: u64,
    #[serde(default)]
    pub buffer_append_stage_turn_wait_ns: u64,
    #[serde(default)]
    pub buffer_append_stage_send_ns: u64,
    #[serde(default)]
    pub buffer_stage_reorder_out_of_order: u64,
    #[serde(default)]
    pub buffer_stage_reorder_current: u64,
    #[serde(default)]
    pub buffer_stage_reorder_max: u64,
    #[serde(default)]
    pub buffer_stage_reorder_max_distance: u64,
    #[serde(default)]
    pub buffer_stage_reorder_gap_events: u64,
    #[serde(default)]
    pub buffer_stage_reorder_gap_wait_ns: u64,
    #[serde(default)]
    pub buffer_stage_reorder_duplicate: u64,
    #[serde(default)]
    pub buffer_stage_reorder_stale: u64,
    #[serde(default)]
    pub buffer_stage_reorder_faults: u64,
    pub buffer_append_log_write_ns: u64,
    pub buffer_append_wait_durable_ns: u64,
    pub buffer_append_prepare_latency_buckets: Vec<u64>,
    #[serde(default)]
    pub buffer_append_order_wait_latency_buckets: Vec<u64>,
    #[serde(default)]
    pub buffer_append_order_hold_latency_buckets: Vec<u64>,
    pub buffer_append_wait_durable_latency_buckets: Vec<u64>,
    pub buffer_append_wait_durable_fine_latency_buckets: Vec<u64>,
    #[serde(default)]
    pub buffer_append_wait_durable_foreground_fine_latency_buckets: Vec<u64>,
    pub buffer_sync_batches: u64,
    pub buffer_sync_flushes: u64,
    #[serde(default)]
    pub buffer_lv2_checkpoint_skipped_epochs: u64,
    pub buffer_sync_batch_ns: u64,
    pub buffer_sync_sleep_ns: u64,
    pub buffer_sync_epochs_committed: u64,
    pub buffer_sync_entries: u64,
    pub buffer_sync_bytes: u64,
    pub buffer_sync_entries_max: u64,
    pub buffer_sync_bytes_max: u64,
    /// Inclusive upper bound for every fine-grained LV2 latency bucket below.
    /// The same bounds apply to each stage, which makes metrics-json snapshots
    /// directly subtractable without changing any legacy histogram semantics.
    pub buffer_lv2_latency_bucket_upper_bounds_ns: Vec<u64>,
    pub buffer_lv2_staging_queue_latency_buckets: Vec<u64>,
    pub buffer_lv2_prepared_queue_latency_buckets: Vec<u64>,
    pub buffer_lv2_group_collect_latency_buckets: Vec<u64>,
    pub buffer_lv2_payload_write_latency_buckets: Vec<u64>,
    pub buffer_lv2_checkpoint_write_latency_buckets: Vec<u64>,
    pub buffer_lv2_root_flush_latency_buckets: Vec<u64>,
    pub buffer_lv2_written_queue_latency_buckets: Vec<u64>,
    pub buffer_lv2_written_to_durable_latency_buckets: Vec<u64>,
    pub buffer_lv2_entry_write_latency_buckets: Vec<u64>,
    pub buffer_lv2_staged_to_durable_latency_buckets: Vec<u64>,
    pub buffer_lv2_watermark_dispatch_latency_buckets: Vec<u64>,
    #[serde(default)]
    pub buffer_lv2_payload_profile_samples: u64,
    #[serde(default)]
    pub buffer_lv2_payload_profile_wall_ns: u64,
    #[serde(default)]
    pub buffer_lv2_payload_profile_cpu_ns: u64,
    #[serde(default)]
    pub buffer_lv2_payload_profile_offcpu_ns: u64,
    #[serde(default)]
    pub buffer_lv2_payload_profile_wall_max_ns: u64,
    #[serde(default)]
    pub buffer_lv2_payload_profile_cpu_max_ns: u64,
    #[serde(default)]
    pub buffer_lv2_payload_profile_offcpu_max_ns: u64,
    #[serde(default)]
    pub buffer_lv2_prepare_threads: u64,
    #[serde(default)]
    pub buffer_lv2_prepare_idle_ns: u64,
    #[serde(default)]
    pub buffer_lv2_prepare_build_ns: u64,
    #[serde(default)]
    pub buffer_lv2_prepare_send_block_ns: u64,
    #[serde(default)]
    pub buffer_lv2_prepare_batches: u64,
    #[serde(default)]
    pub buffer_lv2_lane_threads: u64,
    #[serde(default)]
    pub buffer_lv2_lane_idle_ns: u64,
    #[serde(default)]
    pub buffer_lv2_lane_collect_ns: u64,
    #[serde(default)]
    pub buffer_lv2_lane_opsbuild_ns: u64,
    #[serde(default)]
    pub buffer_lv2_lane_write_ns: u64,
    #[serde(default)]
    pub buffer_lv2_lane_send_block_ns: u64,
    #[serde(default)]
    pub buffer_lv2_lane_epochs: u64,
    #[serde(default)]
    pub buffer_lv2_coord_idle_ns: u64,
    #[serde(default)]
    pub buffer_lv2_coord_ckpt_encode_ns: u64,
    #[serde(default)]
    pub buffer_lv2_coord_ckpt_write_ns: u64,
    #[serde(default)]
    pub buffer_lv2_coord_flush_ns: u64,
    #[serde(default)]
    pub buffer_lv2_coord_publish_ns: u64,
    #[serde(default)]
    pub buffer_lv2_coord_busy_max_ns: u64,
    #[serde(default)]
    pub buffer_lv2_coord_epochs: u64,
    pub buffer_backpressure_events: u64,
    pub buffer_backpressure_wait_ns: u64,
    pub buffer_throttle_count: u64,
    pub buffer_throttle_us_total: u64,
    pub buffer_throttle_us_max: u64,
    #[serde(default)]
    pub buffer_backend_debt_throttle_count: u64,
    #[serde(default)]
    pub buffer_backend_debt_throttle_us_total: u64,
    #[serde(default)]
    pub buffer_backend_debt_throttle_us_max: u64,
    pub buffer_hydration_skipped_due_to_mem_limit: u64,
    pub buffer_hydration_head_bypass_count: u64,
    pub buffer_payload_cache_evict_entries: u64,
    pub buffer_payload_cache_evict_bytes: u64,
    pub buffer_lookup_hits: u64,
    pub buffer_lookup_misses: u64,
    pub buffer_lookup_index_ns: u64,
    pub buffer_lookup_hydrate_ns: u64,
    pub buffer_lookup_hydrate_ops: u64,
    pub buffer_coalesce_hydrate_ns: u64,
    pub buffer_coalesce_hydrate_ops: u64,
    pub buffer_coalesce_hydrate_entries: u64,
    pub buffer_coalesce_hydrate_memory_entries: u64,
    pub buffer_coalesce_hydrate_disk_entries: u64,
    pub buffer_read_ops: u64,
    pub buffer_read_bytes: u64,
    pub read_buffer_hits: u64,
    pub read_lv3_hits: u64,
    pub lv3_read_ops: u64,
    pub lv3_read_compressed_bytes: u64,
    pub lv3_read_decompressed_bytes: u64,
    pub read_pool_requests: u64,
    pub read_pool_batches: u64,
    pub read_pool_batch_ops: u64,
    pub read_pool_queue_wait_ns: u64,
    pub read_pool_coalesce_wait_ns: u64,
    pub read_pool_alloc_ns: u64,
    pub read_pool_submit_wait_ns: u64,
    pub read_pool_decode_ns: u64,
    pub read_pool_queue_wait_latency_buckets: Vec<u64>,
    pub read_pool_submit_wait_latency_buckets: Vec<u64>,
    pub read_pool_decode_latency_buckets: Vec<u64>,
    pub read_pool_worker_requests: Vec<u64>,
    pub read_pool_worker_batches: Vec<u64>,
    pub read_pool_worker_queue_wait_ns: Vec<u64>,
    pub read_pool_worker_submit_wait_ns: Vec<u64>,
    /// Index 0 = foreground, 1 = background. The aggregate `read_pool_*`
    /// counters above mix the two and their mean queue wait is therefore not a
    /// foreground statistic.
    #[serde(default)]
    pub read_pool_class: Vec<ReadPoolClassSnapshot>,
    /// Offered load indexed by `ReadPurpose`: foreground, dedup_verify,
    /// dedup_verify_index, dedup_verify_candidate, dedup_scanner.
    #[serde(default)]
    pub read_pool_purpose_requests: Vec<u64>,
    /// `FlushUnitAgeStats::snapshot`, stage-major.
    pub flush_unit_age: Vec<u64>,
    /// `FrontWaitStats::snapshot`.
    #[serde(default)]
    pub front_wait: Vec<u64>,
    #[serde(default)]
    pub read_pool_worker_count: u64,
    #[serde(default)]
    pub read_pool_foreground_worker_count: u64,
    pub lv3_write_ops: u64,
    pub lv3_write_compressed_bytes: u64,
    pub lv3_write_batch_calls: u64,
    pub lv3_write_batch_ops: u64,
    pub lv3_write_batch_bytes: u64,
    pub lv3_write_batch_ns: u64,
    pub lv3_write_batch_ns_max: u64,
    pub lv3_write_batch_inflight: u64,
    pub lv3_write_batch_inflight_max: u64,
    pub lv3_write_slab_allocs: u64,
    pub lv3_write_slab_bytes: u64,
    pub mem_arena_takes: u64,
    pub mem_arena_hits: u64,
    pub mem_arena_grows: u64,
    pub mem_arena_grow_bytes: u64,
    pub mem_arena_overflow: u64,
    pub mem_arena_lv2_takes: u64,
    pub mem_arena_lv2_hits: u64,
    pub mem_arena_lv2_grows: u64,
    pub mem_arena_lv2_grow_bytes: u64,
    pub mem_arena_lv2_overflow: u64,
    pub mem_slab_zero_bytes: u64,
    pub read_unmapped: u64,
    pub read_crc_errors: u64,
    pub read_crc_errors_foreground: u64,
    pub dedup_verify_mismatches: u64,
    pub read_crc_errors_dedup_scanner: u64,
    pub lv3_units_repaired: u64,
    pub lv3_units_damaged: u64,
    pub lv3_units_reread: u64,
    pub lv3_blocks_repaired: u64,
    pub lv3_blocks_not_repaired: u64,
    pub read_decompress_errors: u64,
    pub read_submit_calls: u64,
    pub read_submit_total_ns: u64,
    pub read_submit_buffer_lookup_ns: u64,
    pub read_submit_meta_get_ns: u64,
    pub read_submit_meta_query_ns: u64,
    pub read_submit_meta_route_ns: u64,
    pub read_submit_unit_io_ns: u64,
    pub read_submit_unit_io_latency_buckets: Vec<u64>,
    pub coalesce_runs: u64,
    pub coalesced_units: u64,
    pub coalesced_lbas: u64,
    pub coalesced_bytes: u64,
    pub coalesce_superseded_entries: u64,
    pub coalesce_superseded_lbas: u64,
    pub compress_units: u64,
    pub compress_input_bytes: u64,
    pub compress_output_bytes: u64,
    pub compress_bypass_units: u64,
    pub compress_bypass_bytes: u64,
    pub compress_run_units: u64,
    pub compress_run_lbas: u64,
    pub compress_run_attempts: u64,
    pub dedup_hits: u64,
    pub dedup_misses: u64,
    pub dedup_skipped_units: u64,
    pub dedup_hit_failures: u64,
    pub dedup_lookup_ops: u64,
    pub dedup_lookup_ns: u64,
    pub dedup_live_check_ops: u64,
    pub dedup_live_check_ns: u64,
    pub dedup_stale_index_entries: u64,
    pub dedup_stale_delete_ns: u64,
    pub dedup_hit_commit_ops: u64,
    pub dedup_hit_commit_ns: u64,
    pub dedup_promotions_committed: u64,
    pub dedup_promotions_failed: u64,
    pub dedup_promote_skipped_inflight: u64,
    pub dedup_cleanup_reconstruct_errors: u64,
    pub dedup_cleanup_delete_errors: u64,
    pub flush_units_written: u64,
    pub flush_unit_bytes: u64,
    pub flush_packed_slots_written: u64,
    pub flush_packed_fragments_written: u64,
    pub flush_packed_bytes: u64,
    pub flush_stale_discards: u64,
    pub flush_seq_rejects: u64,
    pub flush_errors: u64,
    #[serde(default)]
    pub flush_qos_mode: u64,
    #[serde(default)]
    pub flush_qos_rate_bytes_per_sec: u64,
    #[serde(default)]
    pub flush_qos_foreground_bytes_per_sec: u64,
    #[serde(default)]
    pub flush_qos_durable_p99_ns: u64,
    #[serde(default)]
    pub flush_qos_logical_fill_pct: u64,
    #[serde(default)]
    pub flush_qos_physical_fill_pct: u64,
    #[serde(default)]
    pub flush_qos_payload_fill_pct: u64,
    #[serde(default)]
    pub flush_qos_admitted_bytes: u64,
    #[serde(default)]
    pub flush_qos_wait_ns: u64,
    #[serde(default)]
    pub flush_qos_wait_events: u64,
    #[serde(default)]
    pub flush_qos_wait_max_ns: u64,
    #[serde(default)]
    pub flush_qos_waiters: u64,
    #[serde(default)]
    pub flush_qos_waiters_max: u64,
    #[serde(default)]
    pub flush_qos_idle_bypasses: u64,
    #[serde(default)]
    pub flush_qos_emergency_bypasses: u64,
    #[serde(default)]
    pub flush_qos_emergency_transitions: u64,
    #[serde(default)]
    pub flush_qos_rate_increases: u64,
    #[serde(default)]
    pub flush_qos_rate_decreases: u64,
    pub flush_writer_total_ns: u64,
    pub flush_writer_alloc_ns: u64,
    #[serde(default)]
    pub flush_writer_alloc_aligned_ns: u64,
    #[serde(default)]
    pub flush_writer_alloc_aligned_ops: u64,
    #[serde(default)]
    pub flush_writer_alloc_unaligned_ns: u64,
    #[serde(default)]
    pub flush_writer_alloc_unaligned_ops: u64,
    #[serde(default)]
    pub flush_writer_alloc_reserve_miss_ns: u64,
    #[serde(default)]
    pub flush_writer_alloc_reserve_miss_ops: u64,
    #[serde(default)]
    pub flush_writer_stripe_groups_total: u64,
    #[serde(default)]
    pub flush_writer_stripe_single_volume_groups: u64,
    pub flush_writer_io_ns: u64,
    pub flush_writer_bufalloc_ns: u64,
    pub flush_writer_bufzero_ns: u64,
    pub flush_writer_assemble_ns: u64,
    pub flush_writer_submit_ns: u64,
    #[serde(default)]
    pub flush_writer_submit_ops_ns: u64,
    #[serde(default)]
    pub flush_writer_submit_io_ns: u64,
    #[serde(default)]
    pub flush_writer_submit_rollback_ns: u64,
    #[serde(default)]
    pub flush_writer_submit_padding_ns: u64,
    #[serde(default)]
    pub lv3_batch_enqueue_ns: u64,
    #[serde(default)]
    pub lv3_batch_wait_ns: u64,
    #[serde(default)]
    pub lv3_batch_wait_calls: u64,
    #[serde(default)]
    pub lv3_batch_pickup_ns: u64,
    #[serde(default)]
    pub lv3_batch_window_ns: u64,
    #[serde(default)]
    pub lv3_batch_exec_queue_ns: u64,
    #[serde(default)]
    pub lv3_batch_exec_prep_ns: u64,
    #[serde(default)]
    pub lv3_batch_device_ns: u64,
    #[serde(default)]
    pub lv3_batch_reply_ns: u64,
    #[serde(default)]
    pub lv3_batch_requests: u64,
    #[serde(default)]
    pub lv3_batch_bytes_at_dispatch: u64,
    #[serde(default)]
    pub lv3_batch_window_timeouts: u64,
    #[serde(default)]
    pub lv3_batch_target_hits: u64,
    pub lv3_batch_idle_dispatches: u64,
    pub flush_writer_meta_ns: u64,
    pub flush_writer_meta_build_ns: u64,
    pub flush_writer_meta_commit_ns: u64,
    pub flush_writer_meta_candidate_ns: u64,
    pub flush_writer_meta_repair_ns: u64,
    pub flush_writer_meta_commits: u64,
    pub flush_writer_meta_lbas: u64,
    pub flush_writer_meta_pt_commits: u64,
    pub flush_writer_meta_pt_lbas: u64,
    pub flush_writer_meta_packed_commits: u64,
    pub flush_writer_meta_packed_lbas: u64,
    pub flush_writer_cycles: u64,
    pub flush_writer_cycles_full: u64,
    pub flush_writer_cycles_partial: u64,
    pub flush_writer_read_active_cycles: u64,
    pub flush_writer_drained_units: u64,
    pub flush_writer_drained_units_max: u64,
    pub flush_writer_rx_pending_max: u64,
    pub flush_writer_commit_send_ns: u64,
    pub flush_writer_commit_send_ops: u64,
    pub flush_writer_commit_send_len_max: u64,
    pub flush_commit_worker_queue_wait_ns: u64,
    #[serde(default)]
    pub flush_commit_worker_aggregator_residence_ns: u64,
    #[serde(default)]
    pub flush_commit_worker_executor_queue_wait_ns: u64,
    #[serde(default)]
    pub flush_commit_worker_executor_queue_wait_max_ns: u64,
    #[serde(default)]
    pub flush_commit_executor_queue_depth: u64,
    #[serde(default)]
    pub flush_commit_executor_queue_depth_max: u64,
    #[serde(default)]
    pub flush_commit_executors_limit: u64,
    #[serde(default)]
    pub flush_commit_executors_active: u64,
    #[serde(default)]
    pub flush_commit_executors_active_max: u64,
    #[serde(default)]
    pub flush_commit_aggregator_seals_target: u64,
    #[serde(default)]
    pub flush_commit_aggregator_seals_capacity: u64,
    #[serde(default)]
    pub flush_commit_aggregator_seals_deadline: u64,
    #[serde(default)]
    pub flush_commit_aggregator_seals_adaptive_underfill: u64,
    #[serde(default)]
    pub flush_commit_aggregator_seals_pressure: u64,
    #[serde(default)]
    pub flush_commit_aggregator_seals_shutdown: u64,
    #[serde(default)]
    pub flush_commit_worker_service_batches: u64,
    pub flush_commit_worker_service_ns: u64,
    pub flush_commit_worker_jobs: u64,
    pub flush_commit_worker_job_lbas: u64,
    pub flush_commit_worker_drain_batches: u64,
    pub flush_commit_worker_drain_jobs: u64,
    pub flush_commit_worker_drain_lbas: u64,
    pub flush_commit_worker_drain_jobs_max: u64,
    pub flush_commit_worker_drain_lbas_max: u64,
    pub flush_commit_worker_pipeline_issues: u64,
    pub flush_commit_worker_pipeline_depth_max: u64,
    pub flush_commit_worker_pipeline_block_drains: u64,
    pub flush_commit_worker_pipeline_block_drain_ns: u64,
    pub flush_commit_worker_pipeline_opportunistic_drains: u64,
    pub flush_stage_coalesce_send_ns: u64,
    pub flush_stage_coalesce_send_ops: u64,
    pub flush_stage_coalesce_send_len_sum: u64,
    pub flush_stage_coalesce_send_len_max: u64,
    pub flush_stage_dedup_send_ns: u64,
    pub flush_stage_dedup_send_ops: u64,
    pub flush_stage_dedup_send_len_sum: u64,
    pub flush_stage_dedup_send_len_max: u64,
    pub flush_stage_compress_send_ns: u64,
    pub flush_stage_compress_send_ops: u64,
    pub flush_stage_compress_send_len_sum: u64,
    pub flush_stage_compress_send_len_max: u64,
    pub flush_coalesce_active_ns: u64,
    pub flush_coalesce_idle_ns: u64,
    pub flush_coalesce_pending_ns: u64,
    pub flush_coalesce_pending_ops: u64,
    pub flush_coalesce_phase2_dedup_ns: u64,
    pub flush_coalesce_phase3_sort_ns: u64,
    pub flush_coalesce_phase4_merge_ns: u64,
    pub flush_coalesce_walk_ns: u64,
    pub flush_coalesce_walk_calls: u64,
    pub flush_coalesce_walk_arcs: u64,
    pub flush_coalesce_walk_stop_exhausted: u64,
    pub flush_coalesce_walk_stop_budget: u64,
    pub flush_coalesce_walk_undurable_debt_sum: u64,
    pub flush_coalesce_admit_queued: u64,
    pub flush_coalesce_admit_skip_inflight: u64,
    pub flush_coalesce_admit_skip_seen: u64,
    pub flush_coalesce_admit_skip_window: u64,
    pub flush_coalesce_admit_skip_other: u64,
    pub flush_coalesce_loop_ns: u64,
    pub flush_coalesce_loop_iters: u64,
    pub flush_dedup_worker_active_ns: u64,
    pub flush_dedup_worker_idle_ns: u64,
    pub flush_dedup_worker_iters: u64,
    pub flush_compress_worker_active_ns: u64,
    pub flush_compress_worker_idle_ns: u64,
    pub flush_compress_raw_build_ns: u64,
    pub flush_compress_codec_ns: u64,
    pub flush_compress_crc_ns: u64,
    pub flush_commit_worker_rx_idle_ns: u64,
    pub flush_commit_worker_rx_idle_iters: u64,
    pub flush_writer_pt_batches: u64,
    pub flush_writer_pt_units: u64,
    pub flush_writer_pt_lbas: u64,
    pub flush_writer_pt_io_ops: u64,
    pub flush_writer_pt_mark_calls: u64,
    pub flush_writer_pt_mark_lbas: u64,
    pub flush_writer_pt_units_max: u64,
    pub flush_writer_pt_lbas_max: u64,
    pub flush_writer_pt_io_ops_max: u64,
    pub flush_writer_pt_mark_calls_max: u64,
    pub flush_writer_packed_batches: u64,
    pub flush_writer_packed_batch_slots: u64,
    pub flush_writer_packed_batch_lbas: u64,
    pub flush_writer_packed_batch_io_ops: u64,
    pub flush_writer_packed_mark_calls: u64,
    pub flush_writer_packed_mark_lbas: u64,
    pub flush_writer_packed_batch_slots_max: u64,
    pub flush_writer_packed_batch_lbas_max: u64,
    pub flush_writer_packed_batch_io_ops_max: u64,
    pub flush_writer_packed_mark_calls_max: u64,
    pub flush_writer_cleanup_ns: u64,
    pub flush_cleanup_thread_ns: u64,
    pub flush_cleanup_thread_batches: u64,
    pub flush_writer_dedup_index_ns: u64,
    pub flush_writer_mark_flushed_ns: u64,
    pub flush_writer_precheck_live_pba_ops: u64,
    pub flush_writer_precheck_live_pba_ns: u64,
    pub flush_writer_precheck_live_pba_failures: u64,
    pub gc_cycles: u64,
    pub gc_paused_cycles: u64,
    pub gc_candidates_found: u64,
    pub gc_rewrite_attempts: u64,
    pub gc_blocks_rewritten: u64,
    pub gc_retired_blocks_reclaimed: u64,
    pub gc_compactable_dead_blocks: u64,
    pub gc_slot_evac_candidates: u64,
    pub gc_slot_evac_blocks: u64,
    pub gc_slot_evac_incomplete_skips: u64,
    pub gc_slot_evac_cost_cap_skips: u64,
    pub gc_defrag_mode_active: u64,
    pub gc_defrag_targets_active: u64,
    pub gc_defrag_target_blocks: u64,
    #[serde(default)]
    pub gc_defrag_windows_classified: u64,
    #[serde(default)]
    pub gc_defrag_cycles: u64,
    #[serde(default)]
    pub gc_defrag_retired_laps: u64,
    #[serde(default)]
    pub gc_defrag_retired_windows_selected: u64,
    #[serde(default)]
    pub gc_defrag_scan_timeboxed: u64,
    #[serde(default)]
    pub gc_defrag_scan_lock_skipped: u64,
    #[serde(default)]
    pub gc_defrag_walk_skipped: u64,
    #[serde(default)]
    pub gc_rewrite_ring_full_aborts: u64,
    #[serde(default)]
    pub gc_defrag_targets_stale: u64,
    pub gc_defrag_clusters_qualified: u64,
    pub gc_defrag_clusters_rejected: u64,
    pub gc_defrag_candidates: u64,
    pub gc_defrag_blocks_selected: u64,
    pub gc_defrag_blocks_moved: u64,
    #[serde(default)]
    pub gc_defrag_segments_completed: u64,
    #[serde(default)]
    pub gc_defrag_segments_cancelled: u64,
    #[serde(default)]
    pub gc_defrag_dedup_hits_rejected: u64,
    pub allocator_free_extents: u64,
    pub allocator_largest_free_run: u64,
    pub allocator_stripe_capable_blocks: u64,
    pub allocator_free_blocks_in_set: u64,
    #[serde(default)]
    pub allocator_stripe_reserve_blocks: u64,
    #[serde(default)]
    pub allocator_quarantine_target_blocks: u64,
    #[serde(default)]
    pub allocator_quarantine_free_blocks: u64,
    pub flush_writer_stripe_starved_batches: u64,
    #[serde(default)]
    pub flush_writer_group_aligned_ops: u64,
    #[serde(default)]
    pub flush_writer_group_unaligned_ops: u64,
    #[serde(default)]
    pub flush_writer_group_short_extent_allocs: u64,
    #[serde(default)]
    pub flush_writer_group_fallback_units: u64,
    #[serde(default)]
    pub flush_writer_group_unused_blocks: u64,
    #[serde(default)]
    pub flush_writer_raw_split_units: u64,
    #[serde(default)]
    pub flush_writer_raw_split_pieces: u64,
    #[serde(default)]
    pub flush_writer_recut_units: u64,
    #[serde(default)]
    pub flush_writer_recut_blocks_before: u64,
    #[serde(default)]
    pub flush_writer_recut_blocks_after: u64,
    pub gc_errors: u64,
    pub gc_reclaim_premature_free_averted: u64,
    pub gc_lineage_freed_blocks: u64,
    pub gc_lineage_idempotent_frees: u64,
    pub pba_reclaim_stuck: u64,
    pub pba_blocks_retired: u64,
    pub gc_reclaim_grace_deferred: u64,
    pub gc_reclaim_rc_rejected: u64,
    pub gc_retired_blocks_depth: u64,
    pub free_space_discards: u64,
    pub free_space_discarded_blocks: u64,
    #[serde(default)]
    pub gc_reclaim_parallel_workers: u64,
    #[serde(default)]
    pub gc_reclaim_parallel_passes: u64,
    #[serde(default)]
    pub gc_reclaim_parallel_idle_passes: u64,
    #[serde(default)]
    pub gc_reclaim_parallel_blocks: u64,
    #[serde(default)]
    pub gc_reclaim_parallel_busy_ns: u64,
    pub heat_refresh_cycles: u64,
    pub heat_refresh_lbas_scanned: u64,
    pub heat_bumps: u64,
    pub heat_sweeps_completed: u64,
    pub heat_refresh_adaptive_cycles: u64,
    pub gc_heat_deferred_extents: u64,
    pub gc_heat_confirmed_extents: u64,
    pub gc_heat_scans_skipped: u64,
    pub gc_heat_force_confirm_passes: u64,
    pub gc_heat_defer_suppressed: u64,
    pub gc_heat_cold_tail_pushed: u64,
    pub gc_heat_cold_tail_dropped: u64,
    pub dedup_rescan_cycles: u64,
    pub dedup_rescan_skipped_cycles: u64,
    pub dedup_rescan_blocks: u64,
    pub dedup_rescan_hits: u64,
    pub dedup_rescan_misses: u64,
    pub dedup_rescan_errors: u64,
    pub dedup_cold_tail_blocks: u64,
    pub dedup_cold_tail_already_warm: u64,
    pub dedup_cold_tail_errors: u64,
    pub dedup_cold_tail_remaps: u64,
    pub dedup_cold_tail_drained: u64,
    pub dedup_orphan_demoted: u64,
    pub dedup_orphan_retired: u64,
    pub dedup_orphan_skipped_hot: u64,
    pub dedup_orphan_laps: u64,
    pub dedup_scrub_retired: u64,
    pub dedup_ref_bitmap_published: u64,
    pub volume_discard_ops: u64,
    pub volume_discard_lbas: u64,
    pub discard_blocks_freed: u64,
}

impl EngineMetricsSnapshot {
    pub fn saturating_sub(&self, earlier: &Self) -> Self {
        macro_rules! build_sub {
            ($($field:ident),+ $(,)?) => {
                Self {
                    $(
                    $field: self.$field.saturating_sub(earlier.$field),
                    )+
                    // Static topology gauges: the LV2 stage duty cycles are
                    // computed against them, so a delta must carry them through
                    // rather than subtract them to zero.
                    buffer_lv2_prepare_threads: self.buffer_lv2_prepare_threads,
                    buffer_lv2_lane_threads: self.buffer_lv2_lane_threads,
                    flush_qos_mode: self.flush_qos_mode,
                    flush_qos_rate_bytes_per_sec: self.flush_qos_rate_bytes_per_sec,
                    flush_qos_foreground_bytes_per_sec: self.flush_qos_foreground_bytes_per_sec,
                    flush_qos_durable_p99_ns: self.flush_qos_durable_p99_ns,
                    flush_qos_logical_fill_pct: self.flush_qos_logical_fill_pct,
                    flush_qos_physical_fill_pct: self.flush_qos_physical_fill_pct,
                    flush_qos_payload_fill_pct: self.flush_qos_payload_fill_pct,
                    flush_qos_wait_max_ns: self.flush_qos_wait_max_ns,
                    flush_qos_waiters: self.flush_qos_waiters,
                    flush_qos_waiters_max: self.flush_qos_waiters_max,
                    foreground_io_outstanding: self.foreground_io_outstanding,
                    gc_reclaim_parallel_workers: self.gc_reclaim_parallel_workers,
                    buffer_stage_reorder_current: self.buffer_stage_reorder_current,
                    buffer_stage_reorder_max: self.buffer_stage_reorder_max,
                    buffer_stage_reorder_max_distance: self.buffer_stage_reorder_max_distance,
                    flush_commit_executor_queue_depth: self.flush_commit_executor_queue_depth,
                    flush_commit_worker_executor_queue_wait_max_ns: self.flush_commit_worker_executor_queue_wait_max_ns,
                    flush_commit_executor_queue_depth_max: self.flush_commit_executor_queue_depth_max,
                    flush_commit_executors_limit: self.flush_commit_executors_limit,
                    flush_commit_executors_active: self.flush_commit_executors_active,
                    flush_commit_executors_active_max: self.flush_commit_executors_active_max,
                    read_pool_queue_wait_latency_buckets: sub_latency_buckets(
                        &self.read_pool_queue_wait_latency_buckets,
                        &earlier.read_pool_queue_wait_latency_buckets,
                    ),
                    read_pool_submit_wait_latency_buckets: sub_latency_buckets(
                        &self.read_pool_submit_wait_latency_buckets,
                        &earlier.read_pool_submit_wait_latency_buckets,
                    ),
                    read_pool_decode_latency_buckets: sub_latency_buckets(
                        &self.read_pool_decode_latency_buckets,
                        &earlier.read_pool_decode_latency_buckets,
                    ),
                    read_pool_worker_requests: sub_latency_buckets(
                        &self.read_pool_worker_requests,
                        &earlier.read_pool_worker_requests,
                    ),
                    read_pool_worker_batches: sub_latency_buckets(
                        &self.read_pool_worker_batches,
                        &earlier.read_pool_worker_batches,
                    ),
                    read_pool_worker_queue_wait_ns: sub_latency_buckets(
                        &self.read_pool_worker_queue_wait_ns,
                        &earlier.read_pool_worker_queue_wait_ns,
                    ),
                    read_pool_worker_submit_wait_ns: sub_latency_buckets(
                        &self.read_pool_worker_submit_wait_ns,
                        &earlier.read_pool_worker_submit_wait_ns,
                    ),
                    read_pool_class: self
                        .read_pool_class
                        .iter()
                        .enumerate()
                        .map(|(idx, class)| match earlier.read_pool_class.get(idx) {
                            Some(before) => class.saturating_sub(before),
                            None => class.clone(),
                        })
                        .collect(),
                    read_pool_purpose_requests: sub_latency_buckets(
                        &self.read_pool_purpose_requests,
                        &earlier.read_pool_purpose_requests,
                    ),
                    flush_unit_age: sub_latency_buckets(&self.flush_unit_age, &earlier.flush_unit_age),
                    front_wait: sub_latency_buckets(&self.front_wait, &earlier.front_wait),
                    // Pool geometry is static topology, like the LV2 thread
                    // counts above: a delta must carry it so `worker_busy_ns`
                    // can still be normalised into busy workers.
                    read_pool_worker_count: self.read_pool_worker_count,
                    read_pool_foreground_worker_count: self.read_pool_foreground_worker_count,
                    read_submit_unit_io_latency_buckets: sub_latency_buckets(
                        &self.read_submit_unit_io_latency_buckets,
                        &earlier.read_submit_unit_io_latency_buckets,
                    ),
                    ublk_write_queue_wait_latency_buckets: sub_latency_buckets(&self.ublk_write_queue_wait_latency_buckets, &earlier.ublk_write_queue_wait_latency_buckets),
                    ublk_write_worker_latency_buckets: sub_latency_buckets(&self.ublk_write_worker_latency_buckets, &earlier.ublk_write_worker_latency_buckets),
                    ublk_write_completion_wait_latency_buckets: sub_latency_buckets(&self.ublk_write_completion_wait_latency_buckets, &earlier.ublk_write_completion_wait_latency_buckets),
                    buffer_append_prepare_latency_buckets: sub_latency_buckets(&self.buffer_append_prepare_latency_buckets, &earlier.buffer_append_prepare_latency_buckets),
                    buffer_append_order_wait_latency_buckets: sub_latency_buckets(&self.buffer_append_order_wait_latency_buckets, &earlier.buffer_append_order_wait_latency_buckets),
                    buffer_append_order_hold_latency_buckets: sub_latency_buckets(&self.buffer_append_order_hold_latency_buckets, &earlier.buffer_append_order_hold_latency_buckets),
                    buffer_append_wait_durable_latency_buckets: sub_latency_buckets(&self.buffer_append_wait_durable_latency_buckets, &earlier.buffer_append_wait_durable_latency_buckets),
                    buffer_append_wait_durable_fine_latency_buckets: sub_latency_buckets(&self.buffer_append_wait_durable_fine_latency_buckets, &earlier.buffer_append_wait_durable_fine_latency_buckets),
                    buffer_append_wait_durable_foreground_fine_latency_buckets: sub_latency_buckets(&self.buffer_append_wait_durable_foreground_fine_latency_buckets, &earlier.buffer_append_wait_durable_foreground_fine_latency_buckets),
                    buffer_lv2_latency_bucket_upper_bounds_ns: self.buffer_lv2_latency_bucket_upper_bounds_ns.clone(),
                    buffer_lv2_staging_queue_latency_buckets: sub_latency_buckets(&self.buffer_lv2_staging_queue_latency_buckets, &earlier.buffer_lv2_staging_queue_latency_buckets),
                    buffer_lv2_prepared_queue_latency_buckets: sub_latency_buckets(&self.buffer_lv2_prepared_queue_latency_buckets, &earlier.buffer_lv2_prepared_queue_latency_buckets),
                    buffer_lv2_group_collect_latency_buckets: sub_latency_buckets(&self.buffer_lv2_group_collect_latency_buckets, &earlier.buffer_lv2_group_collect_latency_buckets),
                    buffer_lv2_payload_write_latency_buckets: sub_latency_buckets(&self.buffer_lv2_payload_write_latency_buckets, &earlier.buffer_lv2_payload_write_latency_buckets),
                    buffer_lv2_checkpoint_write_latency_buckets: sub_latency_buckets(&self.buffer_lv2_checkpoint_write_latency_buckets, &earlier.buffer_lv2_checkpoint_write_latency_buckets),
                    buffer_lv2_root_flush_latency_buckets: sub_latency_buckets(&self.buffer_lv2_root_flush_latency_buckets, &earlier.buffer_lv2_root_flush_latency_buckets),
                    buffer_lv2_written_queue_latency_buckets: sub_latency_buckets(&self.buffer_lv2_written_queue_latency_buckets, &earlier.buffer_lv2_written_queue_latency_buckets),
                    buffer_lv2_written_to_durable_latency_buckets: sub_latency_buckets(&self.buffer_lv2_written_to_durable_latency_buckets, &earlier.buffer_lv2_written_to_durable_latency_buckets),
                    buffer_lv2_entry_write_latency_buckets: sub_latency_buckets(&self.buffer_lv2_entry_write_latency_buckets, &earlier.buffer_lv2_entry_write_latency_buckets),
                    buffer_lv2_staged_to_durable_latency_buckets: sub_latency_buckets(&self.buffer_lv2_staged_to_durable_latency_buckets, &earlier.buffer_lv2_staged_to_durable_latency_buckets),
                    buffer_lv2_watermark_dispatch_latency_buckets: sub_latency_buckets(&self.buffer_lv2_watermark_dispatch_latency_buckets, &earlier.buffer_lv2_watermark_dispatch_latency_buckets),
                }
            };
        }

        build_sub! {
            uptime_secs,
            volume_create_ops,
            volume_delete_ops,
            volume_open_ops,
            volume_read_ops,
            volume_read_bytes,
            volume_read_total_ns,
            ublk_read_queue_wait_ns,
            ublk_read_worker_ns,
            ublk_read_completion_wait_ns,
            ublk_completion_drain_eventfd_calls,
            ublk_completion_drain_eventfd_items,
            ublk_completion_drain_eventfd_wait_ns,
            ublk_completion_drain_opportunistic_calls,
            ublk_completion_drain_opportunistic_items,
            ublk_completion_drain_opportunistic_wait_ns,
            volume_partial_read_ops,
            volume_write_ops,
            volume_write_bytes,
            volume_write_total_ns,
            ublk_write_queue_wait_ns,
            ublk_write_worker_ns,
            ublk_write_completion_wait_ns,
            volume_partial_write_ops,
            // foreground_io_outstanding is a live gauge preserved above.
            zone_write_dispatches,
            zone_submit_write_ns,
            zone_worker_write_ns,
            zone_write_split_ops,
            zone_write_lbas,
            zone_read_dispatches,
            buffer_appends,
            buffer_append_bytes,
            buffer_log_bytes,
            buffer_log_compressed_entries,
            buffer_write_ops,
            buffer_write_bytes,
            buffer_append_total_ns,
            buffer_append_prepare_ns,
            buffer_append_order_wait_ns,
            buffer_append_order_hold_ns,
            buffer_append_order_wait_max_ns,
            buffer_append_order_hold_max_ns,
            buffer_append_detail_samples,
            buffer_append_detail_backpressure_skips,
            buffer_append_reserve_ns,
            buffer_append_reserve_ring_lock_ns,
            buffer_append_reserve_frontier_lock_ns,
            buffer_append_reserve_ring_relock_ns,
            buffer_append_supersede_scan_ns,
            buffer_append_index_publish_ns,
            buffer_append_ring_publish_ns,
            buffer_append_cache_publish_ns,
            buffer_append_stage_window_wait_ns,
            buffer_append_stage_window_wait_events,
            buffer_append_stage_turn_wait_ns,
            buffer_append_stage_send_ns,
            buffer_stage_reorder_out_of_order,
            // buffer_stage_reorder_{current,max,max_distance} are live/HWM gauges
            // preserved above.
            buffer_stage_reorder_gap_events,
            buffer_stage_reorder_gap_wait_ns,
            buffer_stage_reorder_duplicate,
            buffer_stage_reorder_stale,
            buffer_stage_reorder_faults,
            buffer_append_log_write_ns,
            buffer_append_wait_durable_ns,
            buffer_sync_batches,
            buffer_sync_flushes,
            buffer_lv2_checkpoint_skipped_epochs,
            buffer_sync_batch_ns,
            buffer_sync_sleep_ns,
            buffer_sync_epochs_committed,
            buffer_sync_entries,
            buffer_sync_bytes,
            buffer_sync_entries_max,
            buffer_sync_bytes_max,
            buffer_lv2_payload_profile_samples,
            buffer_lv2_payload_profile_wall_ns,
            buffer_lv2_payload_profile_cpu_ns,
            buffer_lv2_payload_profile_offcpu_ns,
            buffer_lv2_payload_profile_wall_max_ns,
            buffer_lv2_payload_profile_cpu_max_ns,
            buffer_lv2_payload_profile_offcpu_max_ns,
            // buffer_lv2_{prepare,lane}_threads are topology gauges preserved above.
            buffer_lv2_prepare_idle_ns,
            buffer_lv2_prepare_build_ns,
            buffer_lv2_prepare_send_block_ns,
            buffer_lv2_prepare_batches,
            buffer_lv2_lane_idle_ns,
            buffer_lv2_lane_collect_ns,
            buffer_lv2_lane_opsbuild_ns,
            buffer_lv2_lane_write_ns,
            buffer_lv2_lane_send_block_ns,
            buffer_lv2_lane_epochs,
            buffer_lv2_coord_idle_ns,
            buffer_lv2_coord_ckpt_encode_ns,
            buffer_lv2_coord_ckpt_write_ns,
            buffer_lv2_coord_flush_ns,
            buffer_lv2_coord_publish_ns,
            buffer_lv2_coord_busy_max_ns,
            buffer_lv2_coord_epochs,
            buffer_backpressure_events,
            buffer_backpressure_wait_ns,
            buffer_throttle_count,
            buffer_throttle_us_total,
            buffer_throttle_us_max,
            buffer_backend_debt_throttle_count,
            buffer_backend_debt_throttle_us_total,
            buffer_backend_debt_throttle_us_max,
            buffer_hydration_skipped_due_to_mem_limit,
            buffer_hydration_head_bypass_count,
            buffer_payload_cache_evict_entries,
            buffer_payload_cache_evict_bytes,
            buffer_lookup_hits,
            buffer_lookup_misses,
            buffer_lookup_index_ns,
            buffer_lookup_hydrate_ns,
            buffer_lookup_hydrate_ops,
            buffer_coalesce_hydrate_ns,
            buffer_coalesce_hydrate_ops,
            buffer_coalesce_hydrate_entries,
            buffer_coalesce_hydrate_memory_entries,
            buffer_coalesce_hydrate_disk_entries,
            buffer_read_ops,
            buffer_read_bytes,
            read_buffer_hits,
            read_lv3_hits,
            lv3_read_ops,
            lv3_read_compressed_bytes,
            lv3_read_decompressed_bytes,
            read_pool_requests,
            read_pool_batches,
            read_pool_batch_ops,
            read_pool_queue_wait_ns,
            read_pool_coalesce_wait_ns,
            read_pool_alloc_ns,
            read_pool_submit_wait_ns,
            read_pool_decode_ns,
            lv3_write_ops,
            lv3_write_compressed_bytes,
            lv3_write_batch_calls,
            lv3_write_batch_ops,
            lv3_write_batch_bytes,
            lv3_write_batch_ns,
            lv3_write_batch_ns_max,
            lv3_write_batch_inflight,
            lv3_write_batch_inflight_max,
            lv3_write_slab_allocs,
            lv3_write_slab_bytes,
            mem_arena_takes,
            mem_arena_hits,
            mem_arena_grows,
            mem_arena_grow_bytes,
            mem_arena_overflow,
            mem_arena_lv2_takes,
            mem_arena_lv2_hits,
            mem_arena_lv2_grows,
            mem_arena_lv2_grow_bytes,
            mem_arena_lv2_overflow,
            mem_slab_zero_bytes,
            read_unmapped,
            read_crc_errors,
            read_crc_errors_foreground,
            dedup_verify_mismatches,
            read_crc_errors_dedup_scanner,
            lv3_units_repaired,
            lv3_units_damaged,
            lv3_units_reread,
            lv3_blocks_repaired,
            lv3_blocks_not_repaired,
            read_decompress_errors,
            read_submit_calls,
            read_submit_total_ns,
            read_submit_buffer_lookup_ns,
            read_submit_meta_get_ns,
            read_submit_meta_query_ns,
            read_submit_meta_route_ns,
            read_submit_unit_io_ns,
            coalesce_runs,
            coalesced_units,
            coalesced_lbas,
            coalesced_bytes,
            coalesce_superseded_entries,
            coalesce_superseded_lbas,
            compress_units,
            compress_input_bytes,
            compress_output_bytes,
            compress_bypass_units,
            compress_bypass_bytes,
            compress_run_units,
            compress_run_lbas,
            compress_run_attempts,
            dedup_hits,
            dedup_misses,
            dedup_skipped_units,
            dedup_hit_failures,
            dedup_lookup_ops,
            dedup_lookup_ns,
            dedup_live_check_ops,
            dedup_live_check_ns,
            dedup_stale_index_entries,
            dedup_stale_delete_ns,
            dedup_hit_commit_ops,
            dedup_hit_commit_ns,
            dedup_promotions_committed,
            dedup_promotions_failed,
            dedup_promote_skipped_inflight,
            dedup_cleanup_reconstruct_errors,
            dedup_cleanup_delete_errors,
            flush_units_written,
            flush_unit_bytes,
            flush_packed_slots_written,
            flush_packed_fragments_written,
            flush_packed_bytes,
            flush_stale_discards,
            flush_seq_rejects,
            flush_errors,
            flush_qos_admitted_bytes,
            flush_qos_wait_ns,
            flush_qos_wait_events,
            flush_qos_idle_bypasses,
            flush_qos_emergency_bypasses,
            flush_qos_emergency_transitions,
            flush_qos_rate_increases,
            flush_qos_rate_decreases,
            flush_writer_total_ns,
            flush_writer_alloc_ns,
            flush_writer_alloc_aligned_ns,
            flush_writer_alloc_aligned_ops,
            flush_writer_alloc_unaligned_ns,
            flush_writer_alloc_unaligned_ops,
            flush_writer_alloc_reserve_miss_ns,
            flush_writer_alloc_reserve_miss_ops,
            flush_writer_stripe_groups_total,
            flush_writer_stripe_single_volume_groups,
            flush_writer_io_ns,
            flush_writer_bufalloc_ns,
            flush_writer_bufzero_ns,
            flush_writer_assemble_ns,
            flush_writer_submit_ns,
            flush_writer_submit_ops_ns,
            flush_writer_submit_io_ns,
            flush_writer_submit_rollback_ns,
            flush_writer_submit_padding_ns,
            lv3_batch_enqueue_ns,
            lv3_batch_wait_ns,
            lv3_batch_wait_calls,
            lv3_batch_pickup_ns,
            lv3_batch_window_ns,
            lv3_batch_exec_queue_ns,
            lv3_batch_exec_prep_ns,
            lv3_batch_device_ns,
            lv3_batch_reply_ns,
            lv3_batch_requests,
            lv3_batch_bytes_at_dispatch,
            lv3_batch_window_timeouts,
            lv3_batch_target_hits,
            lv3_batch_idle_dispatches,
            flush_writer_meta_ns,
            flush_writer_meta_build_ns,
            flush_writer_meta_commit_ns,
            flush_writer_meta_candidate_ns,
            flush_writer_meta_repair_ns,
            flush_writer_meta_commits,
            flush_writer_meta_lbas,
            flush_writer_meta_pt_commits,
            flush_writer_meta_pt_lbas,
            flush_writer_meta_packed_commits,
            flush_writer_meta_packed_lbas,
            flush_writer_cycles,
            flush_writer_cycles_full,
            flush_writer_cycles_partial,
            flush_writer_read_active_cycles,
            flush_writer_drained_units,
            flush_writer_drained_units_max,
            flush_writer_rx_pending_max,
            flush_writer_commit_send_ns,
            flush_writer_commit_send_ops,
            flush_writer_commit_send_len_max,
            flush_commit_worker_queue_wait_ns,
            flush_commit_worker_aggregator_residence_ns,
            flush_commit_worker_executor_queue_wait_ns,
            flush_commit_aggregator_seals_target,
            flush_commit_aggregator_seals_capacity,
            flush_commit_aggregator_seals_deadline,
            flush_commit_aggregator_seals_adaptive_underfill,
            flush_commit_aggregator_seals_pressure,
            flush_commit_aggregator_seals_shutdown,
            flush_commit_worker_service_batches,
            flush_commit_worker_service_ns,
            flush_commit_worker_jobs,
            flush_commit_worker_job_lbas,
            flush_commit_worker_drain_batches,
            flush_commit_worker_drain_jobs,
            flush_commit_worker_drain_lbas,
            flush_commit_worker_drain_jobs_max,
            flush_commit_worker_drain_lbas_max,
            flush_commit_worker_pipeline_issues,
            flush_commit_worker_pipeline_depth_max,
            flush_commit_worker_pipeline_block_drains,
            flush_commit_worker_pipeline_block_drain_ns,
            flush_commit_worker_pipeline_opportunistic_drains,
            flush_stage_coalesce_send_ns,
            flush_stage_coalesce_send_ops,
            flush_stage_coalesce_send_len_sum,
            flush_stage_coalesce_send_len_max,
            flush_stage_dedup_send_ns,
            flush_stage_dedup_send_ops,
            flush_stage_dedup_send_len_sum,
            flush_stage_dedup_send_len_max,
            flush_stage_compress_send_ns,
            flush_stage_compress_send_ops,
            flush_stage_compress_send_len_sum,
            flush_stage_compress_send_len_max,
            flush_coalesce_active_ns,
            flush_coalesce_idle_ns,
            flush_coalesce_pending_ns,
            flush_coalesce_pending_ops,
            flush_coalesce_phase2_dedup_ns,
            flush_coalesce_phase3_sort_ns,
            flush_coalesce_phase4_merge_ns,
            flush_coalesce_walk_ns,
            flush_coalesce_walk_calls,
            flush_coalesce_walk_arcs,
            flush_coalesce_walk_stop_exhausted,
            flush_coalesce_walk_stop_budget,
            flush_coalesce_walk_undurable_debt_sum,
            flush_coalesce_admit_queued,
            flush_coalesce_admit_skip_inflight,
            flush_coalesce_admit_skip_seen,
            flush_coalesce_admit_skip_window,
            flush_coalesce_admit_skip_other,
            flush_coalesce_loop_ns,
            flush_coalesce_loop_iters,
            flush_dedup_worker_active_ns,
            flush_dedup_worker_idle_ns,
            flush_dedup_worker_iters,
            flush_compress_worker_active_ns,
            flush_compress_worker_idle_ns,
            flush_compress_raw_build_ns,
            flush_compress_codec_ns,
            flush_compress_crc_ns,
            flush_commit_worker_rx_idle_ns,
            flush_commit_worker_rx_idle_iters,
            flush_writer_pt_batches,
            flush_writer_pt_units,
            flush_writer_pt_lbas,
            flush_writer_pt_io_ops,
            flush_writer_pt_mark_calls,
            flush_writer_pt_mark_lbas,
            flush_writer_pt_units_max,
            flush_writer_pt_lbas_max,
            flush_writer_pt_io_ops_max,
            flush_writer_pt_mark_calls_max,
            flush_writer_packed_batches,
            flush_writer_packed_batch_slots,
            flush_writer_packed_batch_lbas,
            flush_writer_packed_batch_io_ops,
            flush_writer_packed_mark_calls,
            flush_writer_packed_mark_lbas,
            flush_writer_packed_batch_slots_max,
            flush_writer_packed_batch_lbas_max,
            flush_writer_packed_batch_io_ops_max,
            flush_writer_packed_mark_calls_max,
            flush_writer_cleanup_ns,
            flush_cleanup_thread_ns,
            flush_cleanup_thread_batches,
            flush_writer_dedup_index_ns,
            flush_writer_mark_flushed_ns,
            flush_writer_precheck_live_pba_ops,
            flush_writer_precheck_live_pba_ns,
            flush_writer_precheck_live_pba_failures,
            gc_cycles,
            gc_paused_cycles,
            gc_candidates_found,
            gc_rewrite_attempts,
            gc_blocks_rewritten,
            gc_retired_blocks_reclaimed,
            gc_compactable_dead_blocks,
            gc_slot_evac_candidates,
            gc_slot_evac_blocks,
            gc_slot_evac_incomplete_skips,
            gc_slot_evac_cost_cap_skips,
            gc_defrag_mode_active,
            gc_defrag_targets_active,
            gc_defrag_target_blocks,
            gc_defrag_windows_classified,
            gc_defrag_cycles,
            gc_defrag_retired_laps,
            gc_defrag_retired_windows_selected,
            gc_defrag_scan_timeboxed,
            gc_defrag_scan_lock_skipped,
            gc_defrag_walk_skipped,
            gc_rewrite_ring_full_aborts,
            gc_defrag_targets_stale,
            gc_defrag_clusters_qualified,
            gc_defrag_clusters_rejected,
            gc_defrag_candidates,
            gc_defrag_blocks_selected,
            gc_defrag_blocks_moved,
            gc_defrag_segments_completed,
            gc_defrag_segments_cancelled,
            gc_defrag_dedup_hits_rejected,
            allocator_free_extents,
            allocator_largest_free_run,
            allocator_stripe_capable_blocks,
            allocator_free_blocks_in_set,
            allocator_stripe_reserve_blocks,
            allocator_quarantine_target_blocks,
            allocator_quarantine_free_blocks,
            flush_writer_stripe_starved_batches,
            flush_writer_group_aligned_ops,
            flush_writer_group_unaligned_ops,
            flush_writer_group_short_extent_allocs,
            flush_writer_group_fallback_units,
            flush_writer_group_unused_blocks,
            flush_writer_raw_split_units,
            flush_writer_raw_split_pieces,
            flush_writer_recut_units,
            flush_writer_recut_blocks_before,
            flush_writer_recut_blocks_after,
            gc_errors,
            gc_reclaim_premature_free_averted,
            gc_lineage_freed_blocks,
            gc_lineage_idempotent_frees,
            pba_reclaim_stuck,
            pba_blocks_retired,
            gc_reclaim_grace_deferred,
            gc_reclaim_rc_rejected,
            gc_retired_blocks_depth,
            free_space_discards,
            free_space_discarded_blocks,
            gc_reclaim_parallel_passes,
            gc_reclaim_parallel_idle_passes,
            gc_reclaim_parallel_blocks,
            gc_reclaim_parallel_busy_ns,
            heat_refresh_cycles,
            heat_refresh_lbas_scanned,
            heat_bumps,
            heat_sweeps_completed,
            heat_refresh_adaptive_cycles,
            gc_heat_deferred_extents,
            gc_heat_confirmed_extents,
            gc_heat_scans_skipped,
            gc_heat_force_confirm_passes,
            gc_heat_defer_suppressed,
            gc_heat_cold_tail_pushed,
            gc_heat_cold_tail_dropped,
            dedup_rescan_cycles,
            dedup_rescan_skipped_cycles,
            dedup_rescan_blocks,
            dedup_rescan_hits,
            dedup_rescan_misses,
            dedup_rescan_errors,
            dedup_cold_tail_blocks,
            dedup_cold_tail_already_warm,
            dedup_cold_tail_errors,
            dedup_cold_tail_remaps,
            dedup_cold_tail_drained,
            dedup_orphan_demoted,
            dedup_orphan_retired,
            dedup_orphan_skipped_hot,
            dedup_orphan_laps,
            dedup_scrub_retired,
            dedup_ref_bitmap_published,
            volume_discard_ops,
            volume_discard_lbas,
            discard_blocks_freed,
        }
    }
}

#[cfg(test)]
mod compatibility_tests {
    use super::*;
    use crate::metrics::EngineMetrics;

    #[test]
    fn new_production_metrics_default_when_reading_an_older_engine() {
        let mut value = serde_json::to_value(EngineMetrics::default().snapshot()).unwrap();
        let object = value.as_object_mut().unwrap();
        for field in [
            "foreground_io_outstanding",
            "buffer_append_wait_durable_foreground_fine_latency_buckets",
            "flush_commit_worker_executor_queue_wait_max_ns",
            "flush_commit_executor_queue_depth",
            "flush_commit_executor_queue_depth_max",
            "flush_commit_executors_limit",
            "flush_commit_executors_active",
            "flush_commit_executors_active_max",
            "flush_commit_worker_service_batches",
            "flush_qos_mode",
            "flush_qos_rate_bytes_per_sec",
            "flush_qos_foreground_bytes_per_sec",
            "flush_qos_durable_p99_ns",
            "flush_qos_logical_fill_pct",
            "flush_qos_physical_fill_pct",
            "flush_qos_payload_fill_pct",
            "flush_qos_admitted_bytes",
            "flush_qos_wait_ns",
            "flush_qos_wait_events",
            "flush_qos_wait_max_ns",
            "flush_qos_waiters",
            "flush_qos_waiters_max",
            "flush_qos_idle_bypasses",
            "flush_qos_emergency_bypasses",
            "flush_qos_emergency_transitions",
            "flush_qos_rate_increases",
            "flush_qos_rate_decreases",
            "gc_defrag_segments_completed",
            "gc_defrag_segments_cancelled",
            "gc_defrag_dedup_hits_rejected",
            "allocator_stripe_reserve_blocks",
            "allocator_quarantine_target_blocks",
            "allocator_quarantine_free_blocks",
            "flush_writer_group_aligned_ops",
            "flush_writer_group_unaligned_ops",
            "flush_writer_group_short_extent_allocs",
            "flush_writer_group_fallback_units",
            "flush_writer_group_unused_blocks",
            "flush_writer_raw_split_units",
            "flush_writer_raw_split_pieces",
            "flush_writer_recut_units",
            "flush_writer_recut_blocks_before",
            "flush_writer_recut_blocks_after",
            "gc_reclaim_parallel_workers",
            "gc_reclaim_parallel_passes",
            "gc_reclaim_parallel_idle_passes",
            "gc_reclaim_parallel_blocks",
            "gc_reclaim_parallel_busy_ns",
            "buffer_append_order_wait_ns",
            "buffer_append_order_hold_ns",
            "buffer_append_order_wait_max_ns",
            "buffer_append_order_hold_max_ns",
            "buffer_append_order_wait_latency_buckets",
            "buffer_append_order_hold_latency_buckets",
        ] {
            assert!(
                object.remove(field).is_some(),
                "missing fixture field {field}"
            );
        }

        let decoded: EngineMetricsSnapshot = serde_json::from_value(value).unwrap();
        assert_eq!(decoded.flush_commit_executor_queue_depth, 0);
        assert_eq!(decoded.flush_commit_executors_limit, 0);
        assert_eq!(decoded.flush_commit_executors_active, 0);
        assert_eq!(decoded.flush_commit_worker_service_batches, 0);
        assert_eq!(decoded.foreground_io_outstanding, 0);
        assert!(decoded
            .buffer_append_wait_durable_foreground_fine_latency_buckets
            .is_empty());
        assert_eq!(decoded.flush_qos_mode, 0);
        assert_eq!(decoded.flush_qos_admitted_bytes, 0);
        assert_eq!(decoded.flush_qos_wait_max_ns, 0);
        assert_eq!(decoded.flush_qos_waiters, 0);
        assert_eq!(decoded.flush_qos_waiters_max, 0);
        assert_eq!(decoded.gc_defrag_segments_completed, 0);
        assert_eq!(decoded.allocator_stripe_reserve_blocks, 0);
        assert_eq!(decoded.flush_writer_group_aligned_ops, 0);
        assert_eq!(decoded.buffer_append_order_wait_ns, 0);
        assert!(decoded.buffer_append_order_wait_latency_buckets.is_empty());
    }

    #[test]
    fn interval_delta_preserves_live_gauges_and_subtracts_counters() {
        let mut earlier = EngineMetricsSnapshot::default();
        earlier.flush_qos_mode = 3;
        earlier.flush_qos_rate_bytes_per_sec = 400;
        earlier.flush_qos_logical_fill_pct = 80;
        earlier.flush_qos_wait_max_ns = 900;
        earlier.flush_qos_waiters = 12;
        earlier.flush_qos_waiters_max = 16;
        earlier.flush_commit_executor_queue_depth = 12;
        earlier.flush_commit_executors_limit = 8;
        earlier.flush_commit_executors_active = 8;
        earlier.foreground_io_outstanding = 9;
        earlier.buffer_stage_reorder_out_of_order = 10;
        earlier.buffer_stage_reorder_current = 9;
        earlier.buffer_stage_reorder_max = 12;
        earlier.buffer_stage_reorder_max_distance = 8;
        earlier.flush_commit_worker_executor_queue_wait_max_ns = 12;
        earlier.flush_commit_executor_queue_depth_max = 12;
        earlier.flush_commit_executors_active_max = 12;
        earlier.flush_qos_admitted_bytes = 10;

        let mut current = EngineMetricsSnapshot::default();
        current.flush_qos_mode = 1;
        current.flush_qos_rate_bytes_per_sec = 128;
        current.flush_qos_logical_fill_pct = 20;
        current.flush_qos_wait_max_ns = 900;
        current.flush_qos_waiters = 2;
        current.flush_qos_waiters_max = 16;
        current.flush_commit_executor_queue_depth = 2;
        current.flush_commit_executors_limit = 8;
        current.flush_commit_executors_active = 1;
        current.foreground_io_outstanding = 3;
        current.buffer_stage_reorder_out_of_order = 25;
        current.buffer_stage_reorder_current = 2;
        current.buffer_stage_reorder_max = 16;
        current.buffer_stage_reorder_max_distance = 11;
        current.flush_commit_worker_executor_queue_wait_max_ns = 12;
        current.flush_commit_executor_queue_depth_max = 12;
        current.flush_commit_executors_active_max = 12;
        current.flush_qos_admitted_bytes = 25;

        let delta = current.saturating_sub(&earlier);
        assert_eq!(delta.flush_qos_mode, 1);
        assert_eq!(delta.flush_qos_rate_bytes_per_sec, 128);
        assert_eq!(delta.flush_qos_logical_fill_pct, 20);
        assert_eq!(delta.flush_qos_wait_max_ns, 900);
        assert_eq!(delta.flush_qos_waiters, 2);
        assert_eq!(delta.flush_qos_waiters_max, 16);
        assert_eq!(delta.flush_commit_executor_queue_depth, 2);
        assert_eq!(delta.flush_commit_executors_limit, 8);
        assert_eq!(delta.flush_commit_executors_active, 1);
        assert_eq!(delta.foreground_io_outstanding, 3);
        assert_eq!(delta.buffer_stage_reorder_out_of_order, 15);
        assert_eq!(delta.buffer_stage_reorder_current, 2);
        assert_eq!(delta.buffer_stage_reorder_max, 16);
        assert_eq!(delta.buffer_stage_reorder_max_distance, 11);
        assert_eq!(delta.flush_commit_worker_executor_queue_wait_max_ns, 12);
        assert_eq!(delta.flush_commit_executor_queue_depth_max, 12);
        assert_eq!(delta.flush_commit_executors_active_max, 12);
        assert_eq!(delta.flush_qos_admitted_bytes, 15);

        current.flush_commit_worker_executor_queue_wait_max_ns = 15;
        current.flush_commit_executor_queue_depth_max = 15;
        current.flush_commit_executors_active_max = 15;
        current.flush_qos_wait_max_ns = 1_200;
        current.flush_qos_waiters_max = 20;
        let grown_hwm = current.saturating_sub(&earlier);
        assert_eq!(grown_hwm.flush_commit_worker_executor_queue_wait_max_ns, 15);
        assert_eq!(grown_hwm.flush_commit_executor_queue_depth_max, 15);
        assert_eq!(grown_hwm.flush_commit_executors_active_max, 15);
        assert_eq!(grown_hwm.flush_qos_wait_max_ns, 1_200);
        assert_eq!(grown_hwm.flush_qos_waiters_max, 20);
    }
}
